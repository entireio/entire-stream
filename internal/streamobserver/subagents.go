package streamobserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	maxRootSessions        = 64
	maxSubagentSessions    = 256
	maxSubagentEntries     = 1024
	updateSubagentSpawned  = "subagent_spawned"
	updateSubagentChanged  = "subagent_update"
	updateSubagentState    = "subagent_state_update"
	fieldSubagentSessionID = "subagentSessionId"
	stateRunning           = "running"
	claudeAgentName        = "Claude Code (hooks)"
)

func childSessionID(parent, agent string) string { return parent + ":agent:" + agent }

func childName(agentID, agentType string) string {
	if agentType == "" {
		return agentID
	}
	return agentType + " (" + agentID + ")"
}

func agentIDFromFile(name string) string {
	if !strings.HasPrefix(name, "agent-") || !strings.HasSuffix(name, ".jsonl") {
		return ""
	}
	id := strings.TrimSuffix(strings.TrimPrefix(name, "agent-"), ".jsonl")
	if validSessionID(id) != nil {
		return ""
	}
	return id
}

// listAgents enumerates only the selected parent's pinned subagents directory,
// never the global Claude store. Bound metadata work as well as content reads.
func (s *sessionStore) listAgents() ([]string, error) {
	root, err := s.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open subagent directory for discovery: %w", err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(maxSubagentEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list subagent transcripts: %w", err)
	}
	if len(entries) > maxSubagentEntries {
		return nil, errors.New("subagent directory entry limit reached (1024)")
	}
	var ids []string
	for _, entry := range entries {
		if id := agentIDFromFile(entry.Name()); id != "" {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func snapshot(w *watched) error {
	info, err := w.store.Lstat(w.name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("discovered transcript is not a regular file (no symlinks)")
	}
	w.fileInfo = info
	w.replayUntil = info.Size()
	return nil
}

// claudeChild reports whether w is a Claude subagent (its store is a root's
// subagents store). Pi subagents count as sessions of their own.
func (w *watched) claudeChild() bool { return w.store != nil && w.store.parent != "" }

func (o *observer) claudeChildren() int {
	n := 0
	for _, w := range o.sessions {
		if w.claudeChild() {
			n++
		}
	}
	return n
}

// root returns the opted-in Claude root session, registering it (and its
// subagent store) on first sight.
func (o *observer) root(ctx context.Context, e Event, name string) (*watched, error) {
	if w := o.sessions[sessionKey(agentClaude, e.SessionID)]; w != nil {
		return w, nil
	}
	store := o.children[e.SessionID]
	if store == nil {
		if len(o.children) >= maxRootSessions {
			if err := o.evictEnded(); err != nil {
				return nil, err
			}
		}
		if len(o.children) >= maxRootSessions {
			return nil, errors.New("observer root session limit reached (64); restart entire stream")
		}
		var err error
		if store, err = o.stores[agentClaude].subagents(e.SessionID); err != nil {
			return nil, err
		}
		// Subscribe before listing children or snapshotting their offsets.
		if err := o.dirs.add(store); err != nil {
			return nil, err
		}
		o.children[e.SessionID] = store
	}
	w, err := o.watch(ctx, Event{SessionID: e.SessionID}, o.stores[agentClaude], name, decodeLine, claudeAgentName)
	if err != nil {
		return nil, err
	}
	if err := o.discover(ctx, store); err != nil {
		return nil, err
	}
	return w, nil
}

func (o *observer) child(ctx context.Context, store *sessionStore, agentID, agentType string) (*watched, error) {
	id := childSessionID(store.parent, agentID)
	w := o.sessions[sessionKey(agentClaude, id)]
	if w != nil {
		if agentType != "" && w.agentType != agentType {
			w.agentType = agentType
			if err := o.out.update(ctx, store.parent, object{fieldSessionUpdate: updateSubagentChanged, fieldSubagentSessionID: id, fieldName: childName(agentID, agentType)}); err != nil {
				return nil, err
			}
		}
		return w, nil
	}
	if o.claudeChildren() >= maxSubagentSessions {
		return nil, errors.New("observer subagent limit reached (256); restart entire stream")
	}
	name, _, err := store.SessionFile(agentID)
	if err != nil {
		return nil, err
	}
	w = &watched{id: id, name: name, store: store, decode: decodeLine, parent: store.parent, agentType: agentType, replaying: true}
	w.skip = func(context.Context) error {
		o.cfg.Report("Claude session " + w.id + ": skipped a transcript record over 4 MiB.")
		return nil
	}
	if err := snapshot(w); err != nil {
		return nil, err
	}
	o.sessions[sessionKey(agentClaude, id)] = w
	if err := o.out.update(ctx, w.parent, object{fieldSessionUpdate: updateSubagentSpawned, fieldSubagentSessionID: id, fieldName: childName(agentID, agentType)}); err != nil {
		return nil, err
	}
	if err := o.announce(ctx, w, claudeAgentName); err != nil {
		return nil, err
	}
	w.wake(time.Now())
	return w, nil
}

func (o *observer) discover(ctx context.Context, store *sessionStore) error {
	ids, err := store.listAgents()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, err := o.child(ctx, store, id, ""); err != nil {
			return err
		}
	}
	return nil
}

// childrenFinished reports whether every subagent read from store reported
// its stop: nothing of theirs is still expected.
func (o *observer) childrenFinished(store *sessionStore) bool {
	for _, w := range o.sessions {
		if w.store == store && (!w.childFinished || w.pendingEnd != "") {
			return false
		}
	}
	return true
}

// forgetChildren drops a closed root's finished subagents and their watch.
func (o *observer) forgetChildren(store *sessionStore) error {
	for key, w := range o.sessions {
		if w.store == store {
			delete(o.sessions, key)
		}
	}
	delete(o.children, store.parent)
	return o.dirs.drop(store)
}

func (o *observer) reconcile(ctx context.Context, changes []storeChange) error {
	for _, change := range changes {
		if change.store.parent != "" && o.children[change.store.parent] == change.store {
			if change.name == "" {
				if err := o.discover(ctx, change.store); err != nil {
					return err
				}
			} else if id := agentIDFromFile(change.name); id != "" {
				// Removal notifications aren't discoveries. Preserve existing offsets;
				// readChanges detects replacement if this name later reappears.
				if _, err := change.store.Lstat(change.name); err == nil {
					if _, err := o.child(ctx, change.store, id, ""); err != nil {
						return err
					}
				} else if !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		}
		for _, w := range o.sessions {
			if w.store == change.store && (change.name == "" || w.name == change.name) {
				w.wake(time.Now())
			}
		}
	}
	return nil
}

// hook validates a Claude hook and registers what it names: its root
// session and, for SubagentStart/SubagentStop, the child. It returns the
// session the event's lifecycle applies to (nil: ignored).
func (o *observer) hook(ctx context.Context, e Event) (*watched, error) {
	name, ok := claudeSession(o.stores[agentClaude], e)
	if !ok {
		o.cfg.Report("Ignored hook: transcript does not match this checkout's Claude session store.")
		return nil, nil //nolint:nilnil // nil watched: hook ignored (reported)
	}
	childEvent := e.Kind == eventSubagentStart || e.Kind == eventSubagentStop
	switch e.Kind {
	case eventSessionStart, eventTurnStart, eventTurnEnd, eventSessionEnd, eventSubagentStart, eventSubagentStop:
	default:
		return nil, nil //nolint:nilnil // nil watched: not a Claude lifecycle hook
	}
	if childEvent {
		candidate, err := o.stores[agentClaude].subagents(e.SessionID)
		if err != nil {
			return nil, err
		}
		_, expected, err := candidate.SessionFile(e.AgentID)
		if err != nil || (e.AgentTranscript != "" && filepath.Clean(expected) != filepath.Clean(e.AgentTranscript)) {
			o.cfg.Report("Ignored hook: invalid subagent identity or transcript path.")
			return nil, nil //nolint:nilnil,nilerr // Invalid hook metadata must not stop other observed sessions.
		}
	} else if e.AgentID != "" {
		return nil, nil //nolint:nilnil // a child-origin root hook never ends or reopens its parent
	}
	w, err := o.root(ctx, e, name)
	if err != nil {
		return nil, err
	}
	if e.Kind == eventSessionStart {
		if err := o.reconcile(ctx, []storeChange{{store: o.children[e.SessionID]}}); err != nil {
			return nil, err
		}
	}
	if !childEvent {
		return w, nil
	}
	parent := w
	w, err = o.child(ctx, o.children[e.SessionID], e.AgentID, e.AgentType)
	if err != nil {
		return nil, err
	}
	// A child hook may be our first discovery of this opted-in parent.
	parent.wake(time.Now())
	if e.Kind == eventSubagentStart {
		if w.pendingEnd != "" {
			w.endAfter = time.Time{}
			if _, err := w.readChanges(ctx, o.out); err != nil {
				return nil, err
			}
		}
		w.childFinished = false
		w.failed = false
		if err := w.reportState(ctx, o.out, stateRunning); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// reportState reports a Claude subagent's state on its parent.
func (w *watched) reportState(ctx context.Context, out *sink, state string) error {
	return out.update(ctx, w.parent, object{fieldSessionUpdate: updateSubagentState, fieldSubagentSessionID: w.id, fieldState: state})
}
