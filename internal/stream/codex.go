package stream

// Codex capture: one passive connection to the shared app-server daemon
// observes an explicitly selected root thread and the subagent threads it
// spawned, at any depth. For each thread it subscribes (thread/resume), reads
// the persisted history (paginated thread/turns/list, which neither loads nor
// runs a thread), sends it, then follows live events. It never answers
// server requests, starts turns, changes configuration or closes agents;
// stopping only unsubscribes this connection. Behaviour validated live
// against app-server 0.162.0 (docs/implementation/evidence/codex-r3-0.162.0).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// codexAttachWait bounds the wait for a brand-new root's first saved
	// turn ("no rollout found"); it is not an upload retry.
	codexAttachWait = 10 * time.Minute
	// codexInbox bounds daemon messages waiting for the capture loop.
	codexInbox = 8192
	// codexChildWait bounds how long a spawned child that Codex has not
	// saved yet is retried before it is left unfollowed.
	codexChildWait = 2 * time.Minute
	// maxThreads bounds the observed tree.
	maxThreads = 64
	// historyPage is the thread/turns/list page size: small, so one page
	// (one daemon frame) stays well under codexFrameLimit.
	historyPage = 5
)

// errSourceEnded ends a stream normally: the observed root ended.
var errSourceEnded = errors.New("the source session ended")

// subagentKinds are the thread source kinds of spawned agents.
var subagentKinds = []string{"subAgent", "subAgentThreadSpawn", "subAgentReview", "subAgentCompact", "subAgentOther"}

type codexSource struct {
	daemon codexDaemonInfo
	root   string
	cwd    string
	conn   *codexConn
	inbox  chan rpcMsg
	over   chan struct{} // closed when the inbox overflowed

	st      *Status
	emit    func(Record)
	threads map[string]*codexThreadState
	paths   map[string]string // agent path (/root/beta) of each child named by a spawn item
	queue   []discovery       // children to attach once the current message is handled
	waiting []discovery       // spawned children Codex has not saved yet, retried
	retryAt time.Time         // when the waiting children are retried next
	// unsaved holds when each child was first found not saved yet, whatever
	// discovery of it is retried: its parent naming it again does not
	// restart the clock.
	unsaved map[string]time.Time
	gaveUp  map[string]bool // unsaved children past codexChildWait, warned about once
}

// discovery is a child seen in a tracked thread, not yet attached.
type discovery struct {
	id, parent, path string
	lastErr          string // the daemon's last answer while not saved
}

// codexThreadState is the per-thread capture state: parsing and replay
// state never crosses threads.
type codexThreadState struct {
	id, parent, path string
	subscribed       bool
	resumeSeq        uint64 // events at or before the subscription response are not live
	announced        bool   // subagent_spawned sent to the parent
	ended            bool
	lastTurn         string                // status of the last finished turn
	turnOpen         bool                  // a turn started and has not finished
	closedSent       bool                  // its parent was told it closed
	items            map[string]*itemState // items of unfinished turns, dropped when their turn ends
	turnsEnded       map[string]bool       // turns fully sent: their later events are ignored
}

type itemState struct {
	done      bool // fully sent (from history or completion)
	streaming bool // started live: deltas are sent
	opened    bool // tool_call sent
	partial   bool // text sent from the history of an unfinished turn
	turn      string
	text      strings.Builder
}

// sourceAttachWait is the status while a brand-new root has no saved turn.
const sourceAttachWait = "attach wait: the new thread has no saved turn yet"

// errNotSaved: Codex has not saved a just-spawned child yet.
var errNotSaved = errors.New("thread not saved yet")

// notSaved reports whether err is the daemon's answer for a thread with
// no saved rollout yet: none at all, or one still empty (a child read
// right after its spawn).
func notSaved(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "no rollout found") || (strings.Contains(msg, "rollout at") && strings.Contains(msg, "is empty")) ||
		strings.Contains(msg, "list_turns is not supported yet") // briefly, as a new thread's first turn starts
}

// readSaved reads a root thread, waiting up to codexAttachWait while a
// brand-new one has no saved turn yet.
func readSaved(ctx context.Context, c *codexConn, id string, onWait func()) (codexThread, error) {
	deadline := time.Now().Add(codexAttachWait)
	for attempt := 0; ; attempt++ {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		t, err := readThread(cctx, c, id)
		cancel()
		if err == nil || !notSaved(err) || time.Now().After(deadline) {
			return t, err
		}
		if attempt == 0 && onWait != nil {
			onWait()
		}
		select {
		case <-ctx.Done():
			return t, fmt.Errorf("attach: %w", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

// newCodexSource connects to the daemon and checks the root is loaded there.
func newCodexSource(ctx context.Context, root string, onWait func()) (*codexSource, error) {
	info, err := codexDaemon(ctx)
	if err != nil {
		return nil, err
	}
	s := &codexSource{daemon: info, root: root, inbox: make(chan rpcMsg, codexInbox), over: make(chan struct{}),
		threads: map[string]*codexThreadState{}, paths: map[string]string{}, unsaved: map[string]time.Time{}, gaveUp: map[string]bool{}}
	s.conn, err = dialCodex(ctx, info.SocketPath, s.receive)
	if err != nil {
		return nil, err
	}
	if err := s.conn.initialize(ctx); err != nil {
		s.conn.close()
		return nil, fmt.Errorf("initialize the Codex daemon connection: %w", err)
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	loaded, err := codexLoaded(cctx, s.conn)
	if err != nil {
		s.conn.close()
		return nil, err
	}
	if !loaded[root] {
		s.conn.close()
		return nil, fmt.Errorf("thread %s is not loaded in the shared Codex daemon (app-server %s); only threads running there can be streamed (see `entire stream list`)", root, info.AppServerVersion)
	}
	t, err := readSaved(ctx, s.conn, root, onWait)
	if err != nil {
		s.conn.close()
		return nil, fmt.Errorf("read thread %s: %w", root, err)
	}
	if t.ParentThreadID != "" {
		s.conn.close()
		return nil, fmt.Errorf("thread %s is a subagent of %s; attach its root instead (`entire stream list`)", root, t.ParentThreadID)
	}
	s.cwd = t.Cwd
	return s, nil
}

// receive runs on the daemon read loop: it must not block.
func (s *codexSource) receive(_ []byte, m rpcMsg) {
	select {
	case s.inbox <- m:
	default:
		select {
		case <-s.over:
		default:
			close(s.over)
		}
	}
}

func (s *codexSource) run(ctx context.Context, st *Status, emit func(Record)) error {
	s.st, s.emit = st, emit
	defer s.conn.close()
	defer s.detach()
	st.update(func(v *View) {
		v.Source, v.Stream = "daemon connected (app-server "+s.daemon.AppServerVersion+")", StreamReplaying
	})
	if err := s.attach(ctx, discovery{id: s.root}); err != nil {
		return s.quiet(ctx, err)
	}
	// Descendants that already exist: the daemon's ancestor index, attached
	// parent first. Children spawned later are found live.
	if err := s.attachDescendants(ctx); err != nil {
		return s.quiet(ctx, err)
	}
	if err := s.drainQueue(ctx); err != nil {
		return s.quiet(ctx, err)
	}
	st.update(func(v *View) {
		v.Source, v.Stream = fmt.Sprintf("subscribed to %d thread(s) (app-server %s)", s.subscribedCount(), s.daemon.AppServerVersion), StreamStreaming
	})
	// One timer, re-armed to the retry deadline (not a fresh delay: steady
	// daemon traffic must not postpone the retry).
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		var retry <-chan time.Time
		if len(s.waiting) > 0 {
			timer.Reset(time.Until(s.retryAt))
			retry = timer.C
		}
		select {
		case <-ctx.Done():
			return nil
		case <-retry:
			s.retryWaiting()
			if err := s.drainQueue(ctx); err != nil {
				return s.quiet(ctx, err)
			}
		case <-s.over:
			return errors.New("daemon events arrived faster than they could be processed; stream incomplete")
		case <-s.conn.done:
			st.update(func(v *View) { v.Source = "daemon disconnected" })
			return fmt.Errorf("the Codex daemon connection closed: %w", s.conn.err)
		case m := <-s.inbox:
			if err := s.handle(m); err != nil {
				return err
			}
			if err := s.drainQueue(ctx); err != nil {
				return s.quiet(ctx, err)
			}
		}
	}
}

func (s *codexSource) subscribedCount() int {
	n := 0
	for _, t := range s.threads {
		if t.subscribed {
			n++
		}
	}
	return n
}

// quiet turns an error caused by stopping into a plain stop.
func (s *codexSource) quiet(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil //nolint:nilerr // the stop is the result; the call it interrupted failed because of it
	}
	return err
}

// attachDescendants attaches the root's existing descendants, each after
// its parent; one whose parent is not in the tree is not followed.
func (s *codexSource) attachDescendants(ctx context.Context) error {
	var all []codexThread
	cursor := ""
	for range 50 {
		p := map[string]any{"ancestorThreadId": s.root, "sourceKinds": subagentKinds, fieldLimit: 50}
		if cursor != "" {
			p["cursor"] = cursor
		}
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		res, err := s.conn.call(cctx, "thread/list", p)
		cancel()
		if err != nil {
			return fmt.Errorf("list the root's subagents: %w", err)
		}
		var r struct {
			Data       []codexThread `json:"data"`
			NextCursor *string       `json:"nextCursor"`
		}
		decodeLenient(res, &r)
		all = append(all, r.Data...)
		if r.NextCursor == nil || *r.NextCursor == "" {
			break
		}
		cursor = *r.NextCursor
	}
	for progress := true; progress; {
		progress = false
		for _, t := range all {
			if s.threads[t.ID] != nil || s.threads[t.ParentThreadID] == nil {
				continue
			}
			d := discovery{id: t.ID, parent: t.ParentThreadID}
			if err := s.attach(ctx, d); errors.Is(err, errNotSaved) {
				s.wait(d, err)
				continue
			} else if err != nil {
				return err
			}
			progress = true
		}
	}
	return nil
}

func (s *codexSource) drainQueue(ctx context.Context) error {
	for len(s.queue) > 0 {
		d := s.queue[0]
		s.queue = s.queue[1:]
		if t := s.threads[d.id]; t != nil {
			if !t.subscribed {
				if err := s.resume(ctx, t); err != nil {
					return err
				}
			}
			continue
		}
		// The parent's item names the child; the daemon confirms ancestry.
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		t, err := readThread(cctx, s.conn, d.id)
		cancel()
		if err != nil && notSaved(err) {
			s.wait(d, err)
			continue
		}
		if err != nil {
			return fmt.Errorf("read subagent %s: %w", d.id, err)
		}
		if t.ParentThreadID != d.parent {
			s.st.event("INFO", "subagent", fmt.Sprintf("%s is not a child of %s (parent %q): not followed", d.id, d.parent, t.ParentThreadID))
			continue
		}
		if err := s.attach(ctx, d); errors.Is(err, errNotSaved) {
			s.wait(d, err)
		} else if err != nil {
			return err
		}
	}
	return nil
}

// wait retries a just-spawned child Codex has not saved yet (its spawn
// item arrives first); one still unsaved after codexChildWait is left
// unfollowed rather than ending the stream.
func (s *codexSource) wait(d discovery, err error) {
	d.lastErr = err.Error()
	since, seen := s.unsaved[d.id]
	if !seen {
		since = time.Now()
		s.unsaved[d.id] = since
		s.st.event("INFO", "subagent", d.id+" not saved by Codex yet: retrying")
	}
	for i, w := range s.waiting {
		if w.id == d.id {
			s.waiting[i].lastErr = d.lastErr
			return
		}
	}
	if time.Since(since) > codexChildWait {
		// Its parent naming it again still retries it once (it may be saved
		// late), but warns only the first time.
		if s.gaveUp[d.id] {
			return
		}
		s.gaveUp[d.id] = true
		s.st.event("WARN", "subagent", fmt.Sprintf("%s still not saved by Codex after %s: not followed (%s)", d.id, codexChildWait, d.lastErr))
		s.st.setThread(d.id, func(v *ThreadView) { v.Phase, v.State = "not followed (not saved by Codex)", stateUnknown })
		return
	}
	s.st.setThread(d.id, func(v *ThreadView) { v.Parent, v.Phase = d.parent, "waiting for Codex to save it" })
	if len(s.waiting) == 0 {
		s.retryAt = time.Now().Add(time.Second)
	}
	s.waiting = append(s.waiting, d)
}

// retryWaiting queues the waiting children again.
func (s *codexSource) retryWaiting() {
	s.queue = append(s.queue, s.waiting...)
	s.waiting = nil
}

// attach subscribes one thread and sends its history. A thread that is not
// loaded (a finished subagent) is only read: subscribing would load it.
func (s *codexSource) attach(ctx context.Context, d discovery) error {
	if len(s.threads) >= maxThreads {
		return fmt.Errorf("more than %d threads in the observed tree; stream incomplete", maxThreads)
	}
	t := &codexThreadState{id: d.id, parent: d.parent, path: d.path, items: map[string]*itemState{}, turnsEnded: map[string]bool{}}
	s.threads[d.id] = t
	if t.parent == "" {
		t.path = "root"
	}
	s.st.setThread(t.id, func(v *ThreadView) { v.Parent, v.Path, v.Phase, v.State = t.parent, t.path, "attaching", stateUnknown })

	var info codexThread
	var err error
	if t.parent == "" {
		info, err = readSaved(ctx, s.conn, t.id, func() {
			s.st.update(func(v *View) { v.Source = sourceAttachWait })
		})
	} else {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		info, err = readThread(cctx, s.conn, t.id)
		cancel()
	}
	if err != nil && t.parent != "" && notSaved(err) {
		delete(s.threads, d.id)
		return fmt.Errorf("%w: %w", errNotSaved, err)
	}
	if err != nil {
		return fmt.Errorf("read thread %s: %w", t.id, err)
	}
	if t.parent != "" {
		// The agent path from the spawn item, plus Codex's nickname for it.
		t.path = firstNonEmpty(s.paths[t.id], t.path, t.id)
		if nick := firstNonEmpty(info.AgentNickname, info.AgentRole); nick != "" {
			t.path += " (" + nick + ")"
		}
	}
	cwd := firstNonEmpty(info.Cwd, s.cwd)
	if info.Status.Type != codexNotLoaded {
		if err := s.subscribe(ctx, t); err != nil {
			if t.parent != "" && notSaved(err) {
				delete(s.threads, d.id)
				return fmt.Errorf("%w: %w", errNotSaved, err)
			}
			return err
		}
		// Status changes before the subscription are not delivered to it:
		// read the status again; later changes arrive live.
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		now, err := readThread(cctx, s.conn, t.id)
		cancel()
		if err != nil {
			return fmt.Errorf("read thread %s: %w", t.id, err)
		}
		info.Status = now.Status
	} else {
		t.ended = true
	}
	s.st.setThread(t.id, func(v *ThreadView) {
		v.Path, v.State = t.path, firstNonEmpty(codexState(info.Status.Type, info.Status.ActiveFlags), info.Status.Type)
	})

	// The child's session is linked under its parent before its own updates.
	if t.parent != "" {
		delete(s.unsaved, t.id) // saved now; one given up on stays, so naming it again does not restart its clock
		delete(s.gaveUp, t.id)
		s.announce(t)
	}
	s.send(t, infoEvent("observer", object{"readOnly": true}))
	s.send(t, infoEvent("agent", object{"initialize": object{"agentInfo": object{fieldName: "Codex", fieldVersion: s.daemon.AppServerVersion}},
		"sessionParams": object{"cwd": cwd}}))
	// History goes out as ordinary updates, each finished turn closed by
	// its turnEnd, not as a bracketed replay: main's server records a
	// replay only into a session with no history yet, and the read-only
	// marker above must come first so control stays refused.
	s.st.setThread(t.id, func(v *ThreadView) { v.Phase = "history" })
	if err := s.history(ctx, t); err != nil {
		return err
	}
	phase := "live"
	if t.ended {
		// Unloaded is not ended: the parent may give it more work, and then
		// it is followed again (requeue).
		phase = "history only (not loaded)"
	}
	s.st.setThread(t.id, func(v *ThreadView) { v.Phase = phase })
	s.st.event("INFO", "attach", fmt.Sprintf("%s %s: history sent, %s", t.path, t.id, phase))
	return nil
}

// subscribe makes the daemon send this connection the thread's live
// events. A brand-new root has no rollout until its first turn: wait.
func (s *codexSource) subscribe(ctx context.Context, t *codexThreadState) error {
	deadline := time.Now().Add(codexAttachWait)
	for attempt := 0; ; attempt++ {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		m, err := s.conn.callMsg(cctx, "thread/resume", map[string]any{fieldThreadID: t.id, "excludeTurns": true})
		cancel()
		if err == nil {
			t.subscribed, t.resumeSeq = true, m.seq
			return nil
		}
		if t.parent != "" || !notSaved(err) || time.Now().After(deadline) {
			return fmt.Errorf("subscribe to %s: %w", t.id, err)
		}
		if attempt == 0 {
			s.st.update(func(v *View) { v.Source = sourceAttachWait })
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("attach: %w", ctx.Err())
		case <-s.conn.done:
			return fmt.Errorf("the Codex daemon connection closed: %w", s.conn.err)
		case <-time.After(time.Second):
		}
	}
}

// history sends the thread's persisted turns, oldest first, page by page.
// Items still in progress are left for their live completion.
func (s *codexSource) history(ctx context.Context, t *codexThreadState) error {
	cursor := ""
	for page := 0; ; page++ {
		if page > 10000 {
			return fmt.Errorf("history of %s did not end; stream incomplete", t.id)
		}
		p := map[string]any{fieldThreadID: t.id, "itemsView": "full", "sortDirection": "asc", fieldLimit: historyPage}
		if cursor != "" {
			p["cursor"] = cursor
		}
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		res, err := s.conn.call(cctx, "thread/turns/list", p)
		cancel()
		if err != nil {
			return fmt.Errorf("read the history of %s: %w; stream incomplete", t.id, err)
		}
		var r struct {
			Data []struct {
				ID     string      `json:"id"`
				Status string      `json:"status"`
				Items  []codexItem `json:"items"`
			} `json:"data"`
			NextCursor *string `json:"nextCursor"`
		}
		decodeLenient(res, &r)
		for _, turn := range r.Data {
			if t.turnsEnded[turn.ID] {
				continue // sent before (a thread observed again)
			}
			open := turn.Status == codexInProgress
			t.turnOpen = open
			for _, it := range turn.Items {
				if st := t.items[it.ID]; st != nil {
					continue // sent before, still in progress
				}
				if !isTextItem(it.Type) && it.Type != itemSubAgent && it.Status == codexInProgress {
					// Running now: shown as running; its final state comes live.
					s.send(t, toolStart(it))
					t.items[it.ID] = &itemState{opened: true, turn: turn.ID}
					continue
				}
				s.sendItem(t, it, nil)
				switch {
				case open && isTextItem(it.Type):
					// Possibly saved part-way: its live completion sends the rest.
					st := &itemState{partial: true, turn: turn.ID}
					st.text.WriteString(itemText(it))
					t.items[it.ID] = st
				case open:
					t.items[it.ID] = &itemState{done: true, turn: turn.ID}
				}
			}
			if !open {
				t.lastTurn = turn.Status
				t.turnsEnded[turn.ID] = true // its items need no state: later events of it are ignored
				s.send(t, turnEnd(turn.Status))
			}
		}
		if r.NextCursor == nil || *r.NextCursor == "" {
			return nil
		}
		cursor = *r.NextCursor
	}
}

// sendItem sends a whole item (st: its live state, nil from history).
func (s *codexSource) sendItem(t *codexThreadState, it codexItem, st *itemState) {
	switch {
	case isTextItem(it.Type):
		for _, u := range textUpdates(it) {
			s.send(t, u)
		}
	case it.Type == itemSubAgent:
		s.send(t, func() object { u := toolStart(it); u[fieldStatus] = statusDone; return u }())
		if it.AgentThreadID != "" { // started, interacted, ...: the child may have new work
			s.discover(t, it.AgentThreadID, it.AgentPath)
		}
	default:
		if st == nil || !st.opened {
			s.send(t, toolStart(it))
		}
		s.send(t, toolFinish(it))
		// A collab spawn (multi_agent v1) names its children only once
		// completed.
		if it.Type == itemCollab && it.Tool == "spawnAgent" {
			for _, id := range it.ReceiverThreadIDs {
				s.discover(t, id, "")
			}
		}
	}
}

// discover records a child named by a tracked thread's item.
func (s *codexSource) discover(parent *codexThreadState, child, path string) {
	if path != "" {
		s.paths[child] = path
	}
	if c := s.threads[child]; c != nil {
		if c.parent == parent.id && !c.announced {
			s.announce(c)
		}
		if c.parent == parent.id && !c.subscribed {
			s.requeue(c) // a known child not followed now: its parent named it again
		}
		return
	}
	s.queue = append(s.queue, discovery{id: child, parent: parent.id, path: path})
}

// requeue schedules following a known, unsubscribed descendant again.
func (s *codexSource) requeue(c *codexThreadState) {
	for _, d := range s.queue {
		if d.id == c.id {
			return
		}
	}
	s.queue = append(s.queue, discovery{id: c.id, parent: c.parent, path: c.path})
}

// resume follows a known descendant again once Codex has loaded it (a
// follow-up from its parent): subscribe, then send the history not sent
// before. A thread still not loaded is left alone; resuming it here would
// load it.
func (s *codexSource) resume(ctx context.Context, t *codexThreadState) error {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	info, err := readThread(cctx, s.conn, t.id)
	cancel()
	if err != nil {
		return fmt.Errorf("read thread %s: %w", t.id, err)
	}
	if info.Status.Type == codexNotLoaded {
		return nil
	}
	if err := s.subscribe(ctx, t); err != nil {
		return err
	}
	if t.closedSent {
		// Reported closed before: it runs again.
		t.closedSent = false
		if p := s.threads[t.parent]; p != nil {
			s.send(p, object{fieldSessUpd: updSubagentState, fieldSubagentSession: t.id, fieldState: "running"})
		}
	}
	t.ended = false
	s.st.setThread(t.id, func(v *ThreadView) {
		v.Phase, v.State = "history", firstNonEmpty(codexState(info.Status.Type, info.Status.ActiveFlags), info.Status.Type)
	})
	if err := s.history(ctx, t); err != nil {
		return err
	}
	s.st.setThread(t.id, func(v *ThreadView) { v.Phase = "live (followed again)" })
	s.st.event("INFO", "attach", fmt.Sprintf("%s %s: loaded again, followed with its new history", t.path, t.id))
	return nil
}

// announce links a child's session under its parent's.
func (s *codexSource) announce(c *codexThreadState) {
	if p := s.threads[c.parent]; p != nil && !c.announced {
		c.announced = true
		s.send(p, spawned(c.id, c.path))
	}
}

// handle processes one live daemon message.
func (s *codexSource) handle(m rpcMsg) error {
	var p struct {
		ThreadID string    `json:"threadId"`
		TurnID   string    `json:"turnId"`
		ItemID   string    `json:"itemId"`
		Delta    string    `json:"delta"`
		Item     codexItem `json:"item"`
		Turn     struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"turn"`
		Status struct {
			Type        string   `json:"type"`
			ActiveFlags []string `json:"activeFlags"`
		} `json:"status"`
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		WillRetry bool `json:"willRetry"`
	}
	decodeLenient(m.Params, &p)
	t := s.threads[p.ThreadID]
	if t == nil {
		return nil // another tree's thread
	}
	if !t.subscribed {
		// Status changes are broadcast: a known descendant loaded again
		// (given new work) is followed again.
		if m.Method == "thread/status/changed" && t.parent != "" && p.Status.Type != "" && p.Status.Type != codexNotLoaded {
			s.requeue(t)
		}
		return nil
	}
	// Sent before this connection subscribed (history covers it), or an
	// event of a turn already sent in full.
	if m.seq <= t.resumeSeq || (p.TurnID != "" && t.turnsEnded[p.TurnID]) {
		return nil
	}
	if len(m.ID) > 0 { // a server request: the agent's own client answers it
		s.st.setThread(t.id, func(v *ThreadView) { v.State = "waiting for approval" })
		s.st.event("INFO", t.path+" "+m.Method, "left to the Codex client")
		return nil
	}
	now := time.Now()
	s.st.update(func(v *View) { v.LastSourceAt = now })
	s.st.setThread(t.id, func(v *ThreadView) { v.LastEvent = now })
	switch m.Method {
	case "item/started":
		it := p.Item
		if st := t.items[it.ID]; st != nil && st.done {
			return nil
		}
		st := &itemState{streaming: it.Type == itemAgentMsg, turn: p.TurnID}
		t.items[it.ID] = st
		if !isTextItem(it.Type) && it.Type != itemSubAgent {
			s.send(t, toolStart(it))
			st.opened = true
		}
	case "item/agentMessage/delta":
		if st := t.items[p.ItemID]; st != nil && st.streaming && !st.done && p.Delta != "" {
			st.text.WriteString(p.Delta)
			s.send(t, chunk(updAgentChunk, p.Delta, p.ItemID))
		}
	case "item/completed":
		it := p.Item
		st := t.items[it.ID]
		if st != nil && st.done {
			return nil
		}
		if st != nil && (st.streaming || st.partial) {
			// Text progress: send only what was not sent yet.
			sent := st.text.String()
			if rest, ok := strings.CutPrefix(itemText(it), sent); ok {
				if rest != "" {
					s.send(t, chunk(textKind(it.Type), rest, it.ID))
				}
			} else {
				s.st.event("INFO", t.path+" "+it.Type, "sent text differs from the completed item")
			}
		} else {
			s.sendItem(t, it, st)
		}
		t.items[it.ID] = &itemState{done: true, turn: p.TurnID}
	case "turn/started":
		if t.turnsEnded[p.Turn.ID] {
			return nil // ended in the history sent already
		}
		t.turnOpen = true
		s.st.setThread(t.id, func(v *ThreadView) { v.State = "turn active" })
	case "turn/completed":
		if t.turnsEnded[p.Turn.ID] {
			return nil // already sent from history: nothing new, and newer state stays
		}
		t.turnsEnded[p.Turn.ID] = true
		t.lastTurn, t.turnOpen = p.Turn.Status, false
		s.send(t, turnEnd(p.Turn.Status))
		for id, st := range t.items { // only this turn's items
			if st.turn == p.Turn.ID {
				delete(t.items, id)
			}
		}
		state := sessionIdle
		if p.Turn.Status == statusFailed {
			state = sessionFailed
		}
		s.st.setThread(t.id, func(v *ThreadView) { v.State = state })
	case "thread/status/changed":
		if p.Status.Type == codexNotLoaded && t.parent != "" {
			// Codex unloaded the child (a v1 closeAgent sends only this):
			// it is done until its parent gives it more work (requeue).
			s.closeChild(t)
			break
		}
		if state := codexState(p.Status.Type, p.Status.ActiveFlags); state != "" {
			s.st.setThread(t.id, func(v *ThreadView) { v.State = state })
		}
	case "error":
		s.st.event("ERROR", t.path+" error", p.Error.Message)
		if !p.WillRetry {
			s.send(t, errorCall(fmt.Sprintf("codex-error-%d", m.seq), p.Error.Message))
		}
	case methodThreadClosed:
		if t.parent == "" {
			t.ended, t.subscribed = true, false
			s.st.setThread(t.id, func(v *ThreadView) { v.State, v.Phase = phaseEnded, phaseEnded })
			return errSourceEnded
		}
		s.closeChild(t)
	}
	return nil
}

// closeChild reports a child Codex closed or unloaded with its final state,
// once; it is followed again if its parent gives it more work.
func (s *codexSource) closeChild(t *codexThreadState) {
	if t.ended {
		return
	}
	t.ended, t.subscribed = true, false
	s.st.setThread(t.id, func(v *ThreadView) { v.State, v.Phase = phaseEnded, phaseEnded })
	if p := s.threads[t.parent]; p != nil {
		t.closedSent = true
		s.send(p, object{fieldSessUpd: updSubagentState, fieldSubagentSession: t.id, fieldState: closedState(t.lastTurn, t.turnOpen)})
	}
}

// phaseEnded is a closed thread's status row state and phase;
// updSubagentState is the update reporting a child's state to its parent.
const (
	phaseEnded       = "ended"
	updSubagentState = "subagent_state_update"
)

// stateCancelled is a child's state when its work was cut short;
// stateUnknown when nothing tells.
const (
	stateCancelled = "cancelled"
	stateUnknown   = "unknown"
)

// closedState is a closed child's final state, from its last turn: Codex
// sends no outcome with thread/closed. Closed mid-turn, or before any turn
// finished, is cancelled: only a completed last turn is completed.
func closedState(lastTurn string, turnOpen bool) string {
	switch {
	case turnOpen, lastTurn == "", lastTurn == statusInterrupted:
		return stateCancelled
	case lastTurn == statusDone, lastTurn == statusFailed:
		return lastTurn
	}
	return stateUnknown
}

// send queues one update for a thread's session.
func (s *codexSource) send(t *codexThreadState, u object) {
	label, ok := u[fieldSessUpd].(string)
	if !ok {
		label = "update"
	}
	s.emit(Record{Session: t.id, Payload: update(t.id, u), Label: t.path + " " + label, Preview: preview(u)})
}

// detach unsubscribes this connection from every thread it subscribed to;
// the threads and their own clients are untouched. Bounded so a stuck
// daemon cannot hold up stop.
func (s *codexSource) detach() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n := 0
	for _, t := range s.threads {
		if !t.subscribed {
			continue
		}
		if _, err := s.conn.call(ctx, "thread/unsubscribe", map[string]any{fieldThreadID: t.id}); err != nil {
			s.st.event("INFO", "thread/unsubscribe", t.id+": "+err.Error())
			continue
		}
		t.subscribed = false
		n++
	}
	s.st.update(func(v *View) { v.Source = fmt.Sprintf("detached (unsubscribed from %d thread(s))", n) })
}

// codexState maps the daemon's native thread status to the shown state.
func codexState(typ string, flags []string) string {
	for _, f := range flags {
		switch f {
		case "waitingOnApproval":
			return "waiting for approval"
		case "waitingOnUserInput":
			return "waiting for user input"
		}
	}
	switch typ {
	case "active":
		return "turn active"
	case sessionIdle:
		return sessionIdle
	case "systemError":
		return sessionFailed
	case codexNotLoaded:
		return "not loaded"
	}
	return ""
}

// codexLoaded returns the threads loaded in the daemon.
func codexLoaded(ctx context.Context, c *codexConn) (map[string]bool, error) {
	res, err := c.call(ctx, "thread/loaded/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var l struct {
		Data []string `json:"data"`
	}
	decodeLenient(res, &l)
	out := map[string]bool{}
	for _, id := range l.Data {
		out[id] = true
	}
	return out, nil
}

func firstNonEmpty(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}
