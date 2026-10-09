package streamobserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

const testAgentType = "Explore"

type observerPacket struct {
	Params struct {
		SessionID string         `json:"sessionId"`
		Update    map[string]any `json:"update"`
	} `json:"params"`
}

type observerCapture struct {
	mu      sync.Mutex
	packets []observerPacket
}

func (c *observerCapture) count(session, kind, state string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, p := range c.packets {
		if p.Params.SessionID == session && p.Params.Update[fieldSessionUpdate] == kind && (state == "" || p.Params.Update[fieldState] == state) {
			n++
		}
	}
	return n
}

func newSubagentObserver(t *testing.T) (*observerState, *observerCapture) {
	t.Helper()
	store := newTestStore(t)
	watch, err := newDirectoryWatch(store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := watch.watcher.Close(); err != nil {
			t.Error(err)
		}
	})
	capture := &observerCapture{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p observerPacket
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		capture.mu.Lock()
		capture.packets = append(capture.packets, p)
		capture.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	return &observerState{store: store, watch: watch, out: &sink{url: server.URL, conn: "producer", client: server.Client()}, cfg: Config{Repo: store.repo, Report: func(string) {}}, sessions: make(map[string]*watched), children: make(map[string]*sessionStore)}, capture
}

func parentEvent(o *observerState, id, kind string) Event {
	return Event{Repo: o.store.repo, SessionID: id, Transcript: filepath.Join(o.store.dir, id+".jsonl"), Kind: kind}
}

func childEvent(o *observerState, parent, agent, kind string) Event {
	e := parentEvent(o, parent, kind)
	e.AgentID = agent
	e.AgentType = testAgentType
	e.AgentTranscript = filepath.Join(o.store.dir, parent, "subagents", "agent-"+agent+".jsonl")
	return e
}

func childFile(t *testing.T, o *observerState, parent, agent, data string) string {
	t.Helper()
	dir := filepath.Join(o.store.dir, parent, "subagents")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "agent-"+agent+".jsonl")
	writeTest(t, path, data)
	return path
}

func readChild(t *testing.T, o *observerState, w *watched) readResult {
	t.Helper()
	for range 20 {
		result, err := w.readChanges(t.Context(), o.out)
		if err != nil {
			t.Fatal(err)
		}
		w.afterRead(time.Now(), result)
		if !result.more {
			return result
		}
	}
	t.Fatal("backlog did not drain")
	return readResult{}
}

func appendTranscript(t *testing.T, path, data string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(data)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
}

const childRecord = "{\"type\":\"assistant\",\"message\":{\"content\":\"child text\"}}\n"

func TestSubagentReplayDiscoveryIsScopedAndDeduplicated(t *testing.T) {
	t.Parallel()
	o, capture := newSubagentObserver(t)
	childFile(t, o, "root", "a", childRecord)
	childFile(t, o, "other", "a", childRecord)
	if err := o.hook(t.Context(), parentEvent(o, "root", eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	id := childSessionID("root", "a")
	w := o.sessions[id]
	if w == nil || w.replayUntil != int64(len(childRecord)) {
		t.Fatal("existing child not snapshotted for replay")
	}
	readChild(t, o, w)
	for range 2 {
		if err := o.reconcile(t.Context(), o.watch.allChanges()); err != nil {
			t.Fatal(err)
		}
		if err := o.hook(t.Context(), childEvent(o, "root", "a", eventSubagentStart)); err != nil {
			t.Fatal(err)
		}
		readChild(t, o, w)
	}
	if len(o.sessions) != 2 || capture.count("root", updateSubagentSpawned, "") != 1 || capture.count(id, "agent_message_chunk", "") != 1 {
		t.Fatal("discovery duplicated content or opted in an unrelated root")
	}
	if err := o.hook(t.Context(), parentEvent(o, "other", eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	if err := o.hook(t.Context(), childEvent(o, "other", "a", eventSubagentStart)); err != nil {
		t.Fatal(err)
	}
	otherID := childSessionID("other", "a")
	if otherID == id || o.sessions[otherID] == w {
		t.Fatal("agent IDs collided across parents")
	}
	readChild(t, o, o.sessions[otherID])
	if capture.count(otherID, "agent_message_chunk", "") != 1 {
		t.Fatal("other opted-in root's child not read")
	}
}

func TestSubagentStopWaitsForCompleteRecordsAndIsIndependent(t *testing.T) {
	t.Parallel()
	o, capture := newSubagentObserver(t)
	if err := o.hook(t.Context(), childEvent(o, "root", "a", eventSubagentStart)); err != nil {
		t.Fatal(err)
	}
	w := o.sessions[childSessionID("root", "a")]
	root := o.sessions["root"]
	// A launch-time tool result and the parent's Stop/SessionEnd do not finish
	// its background child. Child hooks may also be the first opt-in discovery.
	writeTest(t, filepath.Join(o.store.dir, "root.jsonl"), "{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"launch\",\"content\":\"async_launched\"}]}}\n")
	for _, kind := range []string{eventTurnEnd, eventSessionEnd} {
		if err := o.hook(t.Context(), parentEvent(o, "root", kind)); err != nil {
			t.Fatal(err)
		}
		root.endAfter = time.Time{}
		readChild(t, o, root)
	}
	if w.pendingEnd != "" || w.childFinished || !root.ended {
		t.Fatal("parent completion leaked into child lifecycle")
	}
	path := childFile(t, o, "root", "a", strings.TrimSuffix(childRecord, "\n"))
	stop := childEvent(o, "root", "a", eventSubagentStop)
	if err := o.hook(t.Context(), stop); err != nil {
		t.Fatal(err)
	}
	w.endAfter = time.Time{}
	if !readChild(t, o, w).partial || w.childFinished {
		t.Fatal("completed before partial record's newline")
	}
	appendTranscript(t, path, "\n")
	readChild(t, o, w)
	if !w.childFinished || capture.count("root", updateSubagentState, stateCompleted) != 1 {
		t.Fatal("child did not complete after flush")
	}
	if err := o.hook(t.Context(), stop); err != nil {
		t.Fatal(err)
	}
	w.endAfter = time.Time{}
	readChild(t, o, w)
	if capture.count("root", updateSubagentState, stateCompleted) != 1 {
		t.Fatal("duplicate stop emitted duplicate completion")
	}
	appendTranscript(t, path, "{\"type\":\"progress\"}\n")
	readChild(t, o, w)
	if !w.childFinished {
		t.Fatal("hook metadata spuriously resumed child")
	}
	// Another Stop hook can keep Claude running. Do not permanently detach the
	// reader at SubagentStop; new actual content resumes the same child session.
	appendTranscript(t, path, childRecord)
	readChild(t, o, w)
	if w.childFinished || capture.count("root", updateSubagentState, stateRunning) != 2 {
		t.Fatal("continued child did not resume")
	}
	stop.Failed = true
	if err := o.hook(t.Context(), stop); err != nil {
		t.Fatal(err)
	}
	w.endAfter = time.Time{}
	readChild(t, o, w)
	if capture.count("root", updateSubagentState, stateFailed) != 1 {
		t.Fatal("child failure not isolated")
	}
	now := time.Now().Add(2 * settleWindow)
	w.afterRead(now, readResult{})
	if !w.nextRead.IsZero() {
		t.Fatal("completed child kept an idle polling timer")
	}
}

func TestSubagentPendingFailureSurvivesOrdinaryStop(t *testing.T) {
	t.Parallel()
	for _, resume := range []string{"hook", "transcript"} {
		t.Run(resume, func(t *testing.T) {
			t.Parallel()
			o, capture := newSubagentObserver(t)
			path := childFile(t, o, "root", "a", childRecord)
			start := childEvent(o, "root", "a", eventSubagentStart)
			if err := o.hook(t.Context(), start); err != nil {
				t.Fatal(err)
			}
			w := o.sessions[childSessionID("root", "a")]
			readChild(t, o, w)

			stop := childEvent(o, "root", "a", eventSubagentStop)
			stop.Failed = true
			if err := o.hook(t.Context(), stop); err != nil {
				t.Fatal(err)
			}
			stop.Failed = false
			if err := o.hook(t.Context(), stop); err != nil {
				t.Fatal(err)
			}
			w.endAfter = time.Time{}
			readChild(t, o, w)
			if !w.childFinished || capture.count("root", updateSubagentState, stateFailed) != 1 || capture.count("root", updateSubagentState, stateCompleted) != 0 {
				t.Fatal("ordinary stop erased pending child failure")
			}

			if resume == "hook" {
				if err := o.hook(t.Context(), start); err != nil {
					t.Fatal(err)
				}
			} else {
				appendTranscript(t, path, childRecord)
				readChild(t, o, w)
			}
			if w.failed || w.childFinished {
				t.Fatal("resumed child retained previous failure")
			}
			if err := o.hook(t.Context(), stop); err != nil {
				t.Fatal(err)
			}
			w.endAfter = time.Time{}
			readChild(t, o, w)
			if !w.childFinished || capture.count("root", updateSubagentState, stateCompleted) != 1 || capture.count("root", updateSubagentState, stateFailed) != 1 {
				t.Fatal("previous failure leaked into resumed child completion")
			}
		})
	}
}

func TestSubagentDiscoveryRejectsUntrustedPaths(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"id", "path", "parent-path", "missing-id"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			o, _ := newSubagentObserver(t)
			e := childEvent(o, "root", "a", eventSubagentStop)
			switch kind {
			case "id":
				e.AgentID = "../escape"
			case "path":
				e.AgentTranscript = filepath.Join(t.TempDir(), "agent-a.jsonl")
			case "parent-path":
				e.Transcript = filepath.Join(t.TempDir(), "root.jsonl")
			case "missing-id":
				e.AgentID = ""
			}
			if err := o.hook(t.Context(), e); err != nil {
				t.Fatal(err)
			}
			if len(o.sessions) != 0 {
				t.Fatal("invalid discovery registered a session")
			}
		})
	}
	for _, link := range []string{"parent-directory", "subagents-directory", "file"} {
		t.Run(link, func(t *testing.T) {
			t.Parallel()
			o, capture := newSubagentObserver(t)
			outside := t.TempDir()
			target := outside
			path := filepath.Join(o.store.dir, "root")
			if link != "parent-directory" {
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(path, "subagents")
				if link == "file" {
					if err := os.Mkdir(path, 0o700); err != nil {
						t.Fatal(err)
					}
					path = filepath.Join(path, "agent-a.jsonl")
					target = filepath.Join(outside, "secret.jsonl")
					writeTest(t, target, childRecord)
				}
			}
			if err := os.Symlink(target, path); err != nil {
				t.Skipf("symlinks unavailable: %v", err)
			}
			if err := o.hook(t.Context(), parentEvent(o, "root", eventSessionStart)); err == nil {
				t.Fatal("followed symlink")
			}
			if capture.count(childSessionID("root", "a"), "agent_message_chunk", "") != 0 {
				t.Fatal("read external transcript")
			}
		})
	}
}

func TestSharedAncestorWatchAndOverflowDiscoverChildren(t *testing.T) {
	t.Parallel()
	o, _ := newSubagentObserver(t)
	for _, parent := range []string{"one", "two"} {
		if err := o.hook(t.Context(), parentEvent(o, parent, eventSessionStart)); err != nil {
			t.Fatal(err)
		}
	}
	if len(o.watch.watcher.WatchList()) != 1 {
		t.Fatal("missing child stores duplicated ancestor watches")
	}
	childFile(t, o, "one", "a", childRecord)
	if err := o.watch.recover(fsnotify.ErrEventOverflow, o.sessions, func(string) {}); err != nil {
		t.Fatal(err)
	}
	if err := o.reconcile(t.Context(), o.watch.allChanges()); err != nil {
		t.Fatal(err)
	}
	if o.sessions[childSessionID("one", "a")] == nil {
		t.Fatal("overflow missed new child")
	}
	if len(o.watch.watcher.WatchList()) != 2 {
		t.Fatal("moving child watch detached shared ancestor")
	}
	// Exercise native directory creation while another child store is already
	// watched. No child lifecycle hook or recurring scan accompanies this write.
	childFile(t, o, "two", "b", childRecord)
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for o.sessions[childSessionID("two", "b")] == nil {
		select {
		case event := <-o.watch.watcher.Events:
			changes, err := o.watch.changed(event)
			if err != nil {
				t.Fatal(err)
			}
			if err := o.reconcile(t.Context(), changes); err != nil {
				t.Fatal(err)
			}
		case err := <-o.watch.watcher.Errors:
			t.Fatal(err)
		case <-timeout.C:
			t.Fatal("native creation did not discover child")
		}
	}
	if len(o.watch.watcher.WatchList()) != 3 {
		t.Fatal("expected root plus two child-directory watches")
	}
	stop := childEvent(o, "two", "b", eventSubagentStop)
	stop.AgentTranscript = "" // Older payloads may omit the redundant child path.
	if err := o.hook(t.Context(), stop); err != nil {
		t.Fatal(err)
	}
	b := o.sessions[childSessionID("two", "b")]
	if b.pendingEnd != eventSubagentStop || o.sessions[childSessionID("one", "a")].pendingEnd != "" {
		t.Fatal("child stop was not scoped to its parent/agent pair")
	}
	b.endAfter = time.Time{}
	readChild(t, o, b)
}

func TestSubagentLimit(t *testing.T) {
	t.Parallel()
	o, _ := newSubagentObserver(t)
	if err := o.hook(t.Context(), parentEvent(o, "root", eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	for i := range maxSubagentSessions {
		o.sessions[fmt.Sprintf("fake-%d", i)] = &watched{}
	}
	if _, err := o.child(t.Context(), o.children["root"], "extra", ""); err == nil {
		t.Fatal("unbounded child registration")
	}
}
