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
	fieldName              = "name"
	fieldState             = "state"
	stateRunning           = "running"
	stateCompleted         = "completed"
	stateFailed            = "failed"
)

type observerState struct {
	store    *sessionStore
	watch    *directoryWatch
	out      *sink
	cfg      Config
	sessions map[string]*watched
	children map[string]*sessionStore // keyed by opted-in root session ID
}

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

func (o *observerState) announce(ctx context.Context, w *watched) error {
	if err := o.out.update(ctx, w.id, infoEvent("observer", object{"readOnly": true})); err != nil {
		return err
	}
	if err := o.out.update(ctx, w.id, infoEvent("agent", object{"initialize": object{"agentInfo": object{fieldName: "Claude Code (hooks)"}}, "sessionParams": object{"cwd": o.cfg.Repo}})); err != nil {
		return err
	}
	return o.out.update(ctx, w.id, infoEvent("replay", object{fieldState: "start", fieldMethod: "transcript"}))
}

func (o *observerState) parent(ctx context.Context, id, name string) (*watched, error) {
	if w := o.sessions[id]; w != nil {
		return w, nil
	}
	if len(o.children) >= maxRootSessions {
		return nil, errors.New("observer root session limit reached (64); restart entire stream")
	}
	store, err := o.store.subagents(id)
	if err != nil {
		return nil, err
	}
	// Subscribe before listing children or snapshotting their offsets.
	if err := o.watch.add(store); err != nil {
		return nil, err
	}
	w := &watched{id: id, name: name, store: o.store, replaying: true}
	if err := snapshot(w); err != nil {
		return nil, err
	}
	o.sessions[id] = w
	o.children[id] = store
	if err := o.announce(ctx, w); err != nil {
		return nil, err
	}
	o.cfg.Report("Observing Claude session " + id)
	if err := o.discover(ctx, store); err != nil {
		return nil, err
	}
	return w, nil
}

func (o *observerState) child(ctx context.Context, store *sessionStore, agentID, agentType string) (*watched, error) {
	id := childSessionID(store.parent, agentID)
	w := o.sessions[id]
	if w != nil {
		if agentType != "" && w.agentType != agentType {
			w.agentType = agentType
			if err := o.out.update(ctx, store.parent, object{fieldSessionUpdate: updateSubagentChanged, fieldSubagentSessionID: id, fieldName: childName(agentID, agentType)}); err != nil {
				return nil, err
			}
		}
		return w, nil
	}
	if len(o.sessions)-len(o.children) >= maxSubagentSessions {
		return nil, errors.New("observer subagent limit reached (256); restart entire stream")
	}
	name, _, err := store.SessionFile(agentID)
	if err != nil {
		return nil, err
	}
	w = &watched{id: id, name: name, store: store, parent: store.parent, agentType: agentType, replaying: true}
	if err := snapshot(w); err != nil {
		return nil, err
	}
	o.sessions[id] = w
	if err := o.out.update(ctx, w.parent, object{fieldSessionUpdate: updateSubagentSpawned, fieldSubagentSessionID: id, fieldName: childName(agentID, agentType)}); err != nil {
		return nil, err
	}
	if err := o.announce(ctx, w); err != nil {
		return nil, err
	}
	w.wake(time.Now())
	return w, nil
}

func (o *observerState) discover(ctx context.Context, store *sessionStore) error {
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

func (o *observerState) reconcile(ctx context.Context, changes []storeChange) error {
	for _, change := range changes {
		if change.store.parent != "" {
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

func (o *observerState) hook(ctx context.Context, e Event) error {
	name, expected, err := o.store.SessionFile(e.SessionID)
	if err != nil || filepath.Clean(expected) != filepath.Clean(e.Transcript) {
		o.cfg.Report("Ignored hook: transcript does not match this checkout's Claude session store.")
		return nil //nolint:nilerr // Reject invalid discovery metadata without stopping other observed sessions.
	}
	childEvent := e.Kind == eventSubagentStart || e.Kind == eventSubagentStop
	switch e.Kind {
	case eventSessionStart, eventTurnStart, eventTurnEnd, eventSessionEnd, eventSubagentStart, eventSubagentStop:
	default:
		return nil
	}
	if childEvent {
		candidate, err := o.store.subagents(e.SessionID)
		if err != nil {
			return err
		}
		_, expected, err := candidate.SessionFile(e.AgentID)
		if err != nil || (e.AgentTranscript != "" && filepath.Clean(expected) != filepath.Clean(e.AgentTranscript)) {
			o.cfg.Report("Ignored hook: invalid subagent identity or transcript path.")
			return nil //nolint:nilerr // Invalid hook metadata must not stop other observed sessions.
		}
	} else if e.AgentID != "" {
		return nil
	}
	changed, err := o.watch.refresh()
	if err != nil {
		return err
	}
	if changed {
		if err := o.reconcile(ctx, o.watch.allChanges()); err != nil {
			return err
		}
	}
	w, err := o.parent(ctx, e.SessionID, name)
	if err != nil {
		return err
	}
	if e.Kind == eventSessionStart {
		if err := o.reconcile(ctx, []storeChange{{store: o.children[e.SessionID]}}); err != nil {
			return err
		}
	}
	if childEvent {
		w, err = o.child(ctx, o.children[e.SessionID], e.AgentID, e.AgentType)
		if err != nil {
			return err
		}
		// A child hook may be our first discovery of this opted-in parent.
		o.sessions[e.SessionID].wake(time.Now())
		if e.Kind == eventSubagentStart {
			if w.pendingEnd != "" {
				w.endAfter = time.Time{}
				if _, err := w.readChanges(ctx, o.out); err != nil {
					return err
				}
			}
			w.childFinished = false
			w.failed = false
			if err := w.childState(ctx, o.out, stateRunning); err != nil {
				return err
			}
		}
	}
	if w.ended && e.Kind == eventSessionStart {
		w.ended = false
	}
	if e.Kind == eventTurnStart && w.pendingEnd != "" {
		w.endAfter = time.Time{}
		if _, err := w.readChanges(ctx, o.out); err != nil {
			return err
		}
	}
	if e.Kind == eventTurnEnd || e.Kind == eventSessionEnd || e.Kind == eventSubagentStop {
		if e.Kind == eventSubagentStop && w.pendingEnd == eventSubagentStop {
			// StopFailure and SubagentStop can describe the same completion.
			// A later ordinary stop must not erase a pending failure.
			w.failed = w.failed || e.Failed
		} else {
			w.failed = e.Failed
		}
		w.pendingEnd = e.Kind
		w.endAfter = time.Now().Add(endQuietWindow)
	}
	w.wake(time.Now())
	return nil
}

func (w *watched) childState(ctx context.Context, out *sink, state string) error {
	return out.update(ctx, w.parent, object{fieldSessionUpdate: updateSubagentState, fieldSubagentSessionID: w.id, fieldState: state})
}
