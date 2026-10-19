package streamobserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"
)

func (o *observer) registerPi(ctx context.Context, e Event) (*watched, error) {
	store := o.stores[agentPi]
	if store == nil {
		return nil, nil //nolint:nilnil // nil watched: Pi not observed
	}
	if e.Transcript == "" && e.Parent == "" {
		if !slices.Contains(o.noFile, e.SessionID) {
			o.noFile = append(o.noFile, e.SessionID)
			if len(o.noFile) > 256 {
				o.noFile = o.noFile[1:]
			}
			o.cfg.Report("Pi session " + e.SessionID + " has no session file (--no-session?); not streamed.")
		}
		return nil, nil //nolint:nilnil // nil watched: nothing to stream (reported)
	}
	name := ""
	if e.Transcript != "" {
		var err error
		if name, err = store.piFile(e.SessionID, e.Transcript); err != nil {
			o.cfg.Report("Ignored Pi event: " + err.Error())
			return nil, nil //nolint:nilnil,nilerr // nil watched: event ignored (reported)
		}
		if store.flat {
			cwd, err := store.headerCwd(name)
			switch {
			case errors.Is(err, os.ErrNotExist), errors.Is(err, io.EOF):
				return nil, nil //nolint:nilnil // nil watched: Pi writes the file (header first) at its first answer; a later event registers it
			case err != nil:
				o.cfg.Report("Ignored Pi session " + e.SessionID + ": " + err.Error())
				return nil, nil //nolint:nilnil,nilerr // nil watched: event ignored (reported)
			case filepath.Clean(cwd) != filepath.Clean(o.cfg.Repo):
				o.cfg.Report("Ignored Pi session " + e.SessionID + ": its file belongs to another checkout.")
				return nil, nil //nolint:nilnil // nil watched: event ignored (reported)
			}
		}
	}
	d := newPiDecoder(e.SessionID)
	w, err := o.watch(ctx, e, store, name, d.line, "Pi (extension)")
	if err != nil {
		return nil, err
	}
	w.pi, w.parent, w.fileless = d, e.Parent, name == ""
	w.beforeEnd = func(ctx context.Context) error { return o.endChildren(ctx, w) }
	w.skip = func(ctx context.Context) error { return o.incomplete(ctx, w, "a session entry over 4 MiB was skipped") }
	if w.parent != "" {
		if parent := o.piParent(w); parent == nil {
			o.cfg.Report("Pi subagent " + w.id + ": its parent session " + w.parent + " is not observed.")
		} else if w.fileless {
			parent.children = append(parent.children, w) // so the parent's end can end it
		}
	}
	if w.parent != "" && !w.fileless {
		// A subagent with its own file: linked now, without its task.
		if err := o.link(ctx, w, ""); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// preview sends a live preview, marked so the server keeps it out of replay
// history and the viewer replaces it with the final message. Previews are
// never sent while the session's history is being replayed.
func (o *observer) preview(ctx context.Context, e Event) error {
	w := o.sessions[sessionKey(agentPi, e.SessionID)]
	if w == nil || w.pi == nil || w.ended || w.replaying || e.Preview == nil {
		return nil
	}
	p := e.Preview
	if w.pi.final[p.Key] {
		return nil // the final message or tool result was already sent: a late preview would linger or reopen it
	}
	var u object
	switch p.Kind {
	case previewMessage:
		u = textUpdate("agent_message_chunk", p.Text)
	case contentThinking:
		u = textUpdate("agent_thought_chunk", p.Text)
	case previewTool:
		if !w.pi.open[p.Key] {
			return nil // its call isn't read from the file yet (or already finished)
		}
		u = object{fieldSessionUpdate: updateToolCallUpdate, fieldToolCallID: p.Key, fieldStatus: statusInProgress}
		if len(p.Partial) > 0 {
			u["rawOutput"] = p.Partial
		}
	default:
		return nil
	}
	setEntireMeta(u, "preview", object{"key": p.Key, fieldKind: p.Kind})
	return o.out.update(ctx, w.id, u)
}

// firstPrompt sends a new session's first prompt at once: Pi writes the
// session file only at the first answer, so its previews would come before
// the prompt and the server would count the turn as the agent's. Later
// prompts are in the file before their answer.
func (o *observer) firstPrompt(ctx context.Context, w *watched, text string) error {
	readEntries := len(w.pi.parent) > 0 // the decoder has read entries from the file
	if text == "" || w.fileless || w.ended || w.replaying || readEntries || w.pi.early != "" {
		return nil
	}
	if _, err := w.store.Lstat(w.name); !errors.Is(err, os.ErrNotExist) {
		return nil // the file exists (or can't be checked): the prompt is read from it
	}
	return o.out.update(ctx, w.id, w.pi.firstPrompt(text))
}

// previewTool is the kind of a tool's live-output preview (its key is the toolCallId).
const previewTool = "tool"

// previewMessage is the kind of an answer's text preview (its key is session:timestamp).
const previewMessage = "message"

// drain reads a session's file up to date (bounded).
func (o *observer) drain(ctx context.Context, w *watched) error {
	if w.fileless || w.ended {
		return nil
	}
	for range 64 {
		result, err := w.readChanges(ctx, o.out)
		if err != nil {
			return fmt.Errorf("observe session %s: %w", w.id, err)
		}
		if !result.more {
			break
		}
	}
	if w.pi != nil && w.pi.forgot && !w.forgotReported {
		w.forgotReported = true
		o.cfg.Report("Pi session " + w.id + " is long: entries older than the last 4096 can't be shown again after a branch move.")
	}
	return nil
}

// branch applies Pi's session_tree move: Pi writes nothing for it, so the
// file can't show it until the next entry.
func (o *observer) branch(ctx context.Context, w *watched, e Event) error {
	if w.pi == nil || w.fileless || w.ended || e.Leaf == nil {
		return nil
	}
	if err := o.drain(ctx, w); err != nil {
		return err
	}
	w.wake(time.Now()) // drain is bounded: the scheduler reads any rest
	to := ""
	if e.Leaf.New != nil {
		to = *e.Leaf.New
	}
	updates, ok := w.pi.moveTo(to)
	if !ok {
		o.cfg.Report("Pi session " + w.id + ": moved to an entry not read yet; the next entry will show the move.")
		return nil
	}
	for _, u := range updates {
		if err := o.out.update(ctx, w.id, u); err != nil {
			return err
		}
	}
	return nil
}

// childMessage handles a file-less subagent's finished message. Messages
// are numbered from 1; a gap marks the child incomplete. The first prompt
// links the child to the parent's tool call that started it.
func (o *observer) childMessage(ctx context.Context, w *watched, e Event) error {
	if !w.fileless || w.ended || e.Seq <= w.seq {
		return nil // not a file-less subagent, ended, or already received
	}
	if e.Seq > w.seq+1 {
		if err := o.incomplete(ctx, w, gapReason(w.seq+1, e.Seq-1)); err != nil {
			return err
		}
	}
	w.seq = e.Seq
	if !w.linked {
		prompt, _ := piPrompt(e.Message)
		if err := o.link(ctx, w, prompt); err != nil {
			return err
		}
		if w.ended {
			return nil // its parent's end ended it while linking
		}
	}
	updates, err := w.pi.childMessage(e.Message, e.Seq)
	if err != nil {
		// One unreadable message must not stop every session: skip it and
		// mark the child incomplete.
		o.cfg.Report("Pi subagent " + w.id + ": " + err.Error())
		return o.incomplete(ctx, w, fmt.Sprintf("message %d could not be read", e.Seq))
	}
	for _, u := range updates {
		if err := o.out.update(ctx, w.id, u); err != nil {
			return err
		}
	}
	return nil
}

func gapReason(from, to int) string {
	if from == to {
		return fmt.Sprintf("message %d did not arrive", from)
	}
	return fmt.Sprintf("messages %d to %d did not arrive", from, to)
}

// filelessLifecycle applies a file-less subagent's turn and session ends.
func (o *observer) filelessLifecycle(ctx context.Context, w *watched, e Event) error {
	if w.ended {
		return nil
	}
	switch e.Kind {
	case eventTurnStart:
		w.turnOpen, w.pi.lastStop = true, ""
	case eventTurnEnd:
		w.turnOpen = false
		return o.out.update(ctx, w.id, infoEvent("turnEnd", object{"stopReason": w.stopReason(e.Failed)}))
	case eventSessionEnd:
		w.endSeen = true
		if e.Seq > w.seq {
			if err := o.incomplete(ctx, w, gapReason(w.seq+1, e.Seq)); err != nil {
				return err
			}
		}
		if e.Failed {
			if err := o.incomplete(ctx, w, "the subagent could not send all its messages"); err != nil {
				return err
			}
		}
		return o.endChild(ctx, w, childEndState(w, false))
	}
	return nil
}

// piParent is a Pi subagent's parent session, if observed.
func (o *observer) piParent(child *watched) *watched {
	parent := o.sessions[sessionKey(agentPi, child.parent)]
	if parent == nil || parent.pi == nil {
		return nil
	}
	return parent
}

// link announces a subagent on its parent (subagent_spawned). A prompt is
// matched to the parent's open subagent tool calls after reading the
// parent's file up to date. Without an observed parent nothing is sent and
// a later message tries again.
func (o *observer) link(ctx context.Context, child *watched, prompt string) error {
	parent := o.piParent(child)
	if parent == nil {
		return nil
	}
	if prompt != "" {
		// Reading the parent can finish its turn, which may end (and link) this child.
		if err := o.drain(ctx, parent); err != nil {
			return err
		}
		if child.linked || child.ended {
			return nil
		}
	}
	child.linked = true
	if child.fileless && !slices.Contains(parent.children, child) {
		parent.children = append(parent.children, child) // the parent registered after it
	}
	name, task := child.id, ""
	if prompt != "" {
		if callID, agent, text, ok := parent.pi.match(prompt); ok {
			child.callID, task = callID, text
			if agent != "" {
				name = agent
			}
		}
	}
	u := object{fieldSessionUpdate: "subagent_spawned", "subagentSessionId": child.id, fieldName: name, "task": task}
	if child.callID != "" {
		u[fieldToolCallID] = child.callID // the parent's subagent call
	}
	return o.out.update(ctx, parent.id, u)
}

// incomplete marks a session whose content didn't all arrive; each
// distinct reason is reported once.
func (o *observer) incomplete(ctx context.Context, w *watched, reason string) error {
	if w.incomplete[reason] {
		return nil
	}
	if w.incomplete == nil {
		w.incomplete = map[string]bool{}
	}
	w.incomplete[reason] = true
	o.cfg.Report("Pi session " + w.id + " is incomplete: " + reason)
	return o.out.update(ctx, w.id, infoEvent("incomplete", object{"reason": reason}))
}

// childState reports a subagent's final state on its parent.
func (o *observer) childState(ctx context.Context, child *watched, state string) error {
	parent := o.piParent(child)
	if parent == nil || !child.linked {
		return nil // never announced on its parent
	}
	return o.out.update(ctx, parent.id, object{fieldSessionUpdate: "subagent_state_update", "subagentSessionId": child.id, fieldState: state})
}

// endChild ends a file-less subagent: its state on the parent, then close.
// It then frees its session slot; its id is kept (bounded) so a late event
// is dropped instead of starting a new session.
func (o *observer) endChild(ctx context.Context, child *watched, state string) error {
	if child.ended {
		return nil
	}
	child.ended = true
	if !child.linked {
		if err := o.link(ctx, child, ""); err != nil {
			return err
		}
	}
	if err := o.childState(ctx, child, state); err != nil {
		return err
	}
	if err := o.out.close(ctx, child.id); err != nil {
		return err
	}
	key := sessionKey(agentPi, child.id)
	delete(o.sessions, key)
	o.gone = append(o.gone, key)
	if len(o.gone) > 256 {
		o.gone = o.gone[1:]
	}
	if parent := o.piParent(child); parent != nil {
		parent.children = slices.DeleteFunc(parent.children, func(c *watched) bool { return c == child })
	}
	return nil
}

// endChildren runs when a parent's turn has finished (after the quiet
// window, so a child's last messages and end have had time to arrive), just
// before its turn end and close are sent, so the parent is still open. It
// ends the file-less subagents still open: those whose call got its result
// (killed, if they never reported their end) and those never matched to a
// call; when the parent's session ended (Ctrl-C, quit), all of them,
// cancelled unless their call completed. Children with their own file end
// through their file and events.
func (o *observer) endChildren(ctx context.Context, parent *watched) error {
	failed := map[string]bool{}
	closed := map[string]bool{}
	for _, c := range parent.pi.takeClosed() {
		closed[c.callID], failed[c.callID] = true, c.failed
	}
	for _, child := range slices.Clone(parent.children) { // endChild removes ended children
		open := child.callID != "" && !closed[child.callID]
		if child.ended || !child.fileless || (open && parent.pendingEnd != eventSessionEnd) {
			continue
		}
		if err := o.endOrphan(ctx, child, open || child.callID == "" || failed[child.callID]); err != nil {
			return err
		}
	}
	return nil
}

// endOrphan ends a file-less subagent its parent's turn left open.
func (o *observer) endOrphan(ctx context.Context, child *watched, failed bool) error {
	if !child.endSeen {
		if err := o.incomplete(ctx, child, "ended without reporting its end"); err != nil {
			return err
		}
	}
	state := statusCompleted
	if failed {
		state = statusCancelled
	}
	return o.endChild(ctx, child, state)
}

// Subagent states reported on the parent (subagent_state_update), with
// statusCompleted.
const statusFailed = "failed"
const statusCancelled = "cancelled"

// childEndState is a subagent's final state at its session end: from its
// last stopReason, but cancelled if its turn never ended (killed mid-turn).
// A last stopReason of toolUse alone is a normal end (tools that terminate
// the loop).
func childEndState(w *watched, failed bool) string {
	state := piState(w.pi.lastStop, failed)
	if w.turnOpen && state == statusCompleted {
		return statusCancelled
	}
	return state
}

// piState maps a subagent's last stopReason to its final state.
func piState(stopReason string, failed bool) string {
	switch {
	case failed || stopReason == stopError:
		return statusFailed
	case stopReason == "aborted":
		return statusCancelled
	}
	return statusCompleted
}
