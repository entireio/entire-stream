package claude

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// snapshotLine is a real-shaped first transcript line without a cwd.
const snapshotLine = `{"type":"file-history-snapshot","messageId":"0b2b1c1e-6a52-4a8e-9f0e-2d7c1d6b2f10","snapshot":{"messageId":"0b2b1c1e-6a52-4a8e-9f0e-2d7c1d6b2f10","trackedFileBackups":{},"timestamp":"2026-03-18T00:03:14.990Z"},"isSnapshotUpdate":false}` + "\n"

// userLine is a real Claude transcript line, which the adapter turns into a
// record, of session id run in cwd.
func userLine(cwd, id string) string {
	line, err := json.Marshal(map[string]any{
		"parentUuid": nil, "isSidechain": false, "userType": "external", "type": "user",
		"message":   map[string]string{"role": "user", "content": "I need to revert a change to my last commit message"},
		"uuid":      "55d2b925-6228-4ab1-9a5f-9c31fb9f4a29",
		"timestamp": "2026-03-18T00:03:14.992Z",
		"cwd":       cwd, "sessionId": id, "version": "2.1.3", "gitBranch": "main",
	})
	if err != nil {
		panic(err)
	}
	return string(line) + "\n"
}

// fakeSession records what the agent package asks of one started session.
type fakeSession struct {
	mu            sync.Mutex
	changed       int
	calls         []string // "ended", "flush", "stop", in order
	flushDeadline bool     // Flush had a context with a deadline
	hang          chan struct{}
}

func (s *fakeSession) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *fakeSession) Ended()   { s.record("ended") }
func (s *fakeSession) Stop()    { s.record("stop") }

func (s *fakeSession) record(call string) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
}

func (s *fakeSession) Flush(ctx context.Context) error {
	s.mu.Lock()
	_, s.flushDeadline = ctx.Deadline()
	s.calls = append(s.calls, "flush")
	hang := s.hang
	s.mu.Unlock()
	if hang != nil {
		<-hang
	}
	return ctx.Err()
}

func (s *fakeSession) changes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

func (s *fakeSession) log() (calls string, deadline bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, ","), s.flushDeadline
}

// fakeStarter records every Start.
type fakeStarter struct {
	hang     chan struct{} // given to every session's Flush
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &fakeSession{hang: f.hang}
	f.starts = append(f.starts, t)
	f.sessions = append(f.sessions, s)
	return s, nil
}

// started returns the transcripts and sessions started for id, in order.
func (f *fakeStarter) started(id string) ([]sessionsource.Transcript, []*fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ts []sessionsource.Transcript
	var ss []*fakeSession
	for i, t := range f.starts {
		if t.SessionID == id {
			ts = append(ts, t)
			ss = append(ss, f.sessions[i])
		}
	}
	return ts, ss
}

// nonAlphanumeric is what Claude replaces with '-' in a launch folder's
// ASCII path to name its project store.
var nonAlphanumeric = regexp.MustCompile(`[^a-zA-Z0-9]`)

// env is a temporary Claude home and checkout.
type env struct {
	t    *testing.T
	home string
	repo string // "my repo": the encoding turns the space into '-'
	cfg  Config
}

func newEnv(t *testing.T) *env {
	t.Helper()
	base := t.TempDir()
	e := &env{t: t, home: filepath.Join(base, "claude-home"), repo: filepath.Join(base, "my repo")}
	if err := os.MkdirAll(e.repo, 0o700); err != nil {
		t.Fatal(err)
	}
	e.cfg = Config{Repo: e.repo, ClaudeHome: e.home}
	return e
}

// store is the project store of launch directory dir.
func (e *env) store(dir string) string {
	return filepath.Join(e.home, "projects", nonAlphanumeric.ReplaceAllString(dir, "-"))
}

// transcript is the path of session id launched in dir.
func (e *env) transcript(dir, id string) string { return filepath.Join(e.store(dir), id+".jsonl") }

// write appends lines to path, creating it and its directories.
func write(t *testing.T, path string, lines ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range lines {
		if _, err := f.WriteString(l); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// eventually polls cond until it holds or a deadline passes.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// following is a running Follow.
type following struct {
	t       *testing.T
	starter *fakeStarter
	cancel  context.CancelFunc
	end     chan struct{}
	done    chan error
}

// follow runs Follow on s with cfg and starter until the test ends.
func follow(t *testing.T, cfg Config, s Session, starter *fakeStarter) *following {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &following{t: t, starter: starter, cancel: cancel, end: make(chan struct{}), done: make(chan error, 1)}
	go func() { f.done <- Follow(ctx, cfg, s, starter, f.end) }()
	t.Cleanup(func() {
		cancel()
		if err := <-f.done; err != nil {
			t.Errorf("Follow: %v", err)
		}
	})
	return f
}

// returned waits for Follow to return and gives its error.
func (f *following) returned() error {
	f.t.Helper()
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		return err
	case <-time.After(20 * time.Second):
		f.t.Fatal("Follow did not return")
		return nil
	}
}

// startedOnce waits for id's first Start and returns it.
func (f *following) startedOnce(id string) (sessionsource.Transcript, *fakeSession) {
	f.t.Helper()
	eventually(f.t, id+" to start", func() bool { ts, _ := f.starter.started(id); return len(ts) > 0 })
	ts, ss := f.starter.started(id)
	return ts[0], ss[0]
}

func (f *following) startCount(id string) int {
	ts, _ := f.starter.started(id)
	return len(ts)
}

// changedAfter appends a line to path and waits for s to see a Changed.
func changedAfter(t *testing.T, s *fakeSession, path, line string) {
	t.Helper()
	before := s.changes()
	write(t, path, line)
	eventually(t, "Changed after a write", func() bool { return s.changes() > before })
}

const sessionID = "8f2d0c4e-3b1a-4c55-9d7e-1a2b3c4d5e6f"

// A transcript written line by line starts once, and each write is seen
// with a Changed; the stream reads the transcript read-only with the Claude
// adapter, from the session's own store.
func TestFollowStartsOnceAndChangesPerWrite(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	path := e.transcript(e.repo, sessionID)
	write(t, path, snapshotLine, userLine(e.repo, sessionID))
	s, err := Expect(e.cfg, e.repo, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s, &fakeStarter{})
	tr, sess := f.startedOnce(sessionID)
	if tr.Agent != AgentName || tr.CWD != e.repo || tr.ParentSessionID != "" || tr.Subagents == nil {
		t.Fatalf("transcript = %+v", tr)
	}
	for range 3 {
		changedAfter(t, sess, path, userLine(e.repo, sessionID))
	}
	if n := f.startCount(sessionID); n != 1 {
		t.Fatalf("started %d times, want once", n)
	}

	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil || !strings.HasPrefix(string(data), snapshotLine) {
		t.Fatalf("read %q, %v", data, err)
	}
	if _, err := file.WriteString("x"); err == nil {
		t.Fatal("the transcript was opened writable")
	}
	if records := tr.NewAdapter().Feed(data); len(records) == 0 {
		t.Fatal("the Claude adapter returned no records")
	}
	// Open refuses a transcript replaced by a symlink.
	target := filepath.Join(t.TempDir(), "real.jsonl")
	write(t, target, userLine(e.repo, sessionID))
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	if file, err := tr.Open(); err == nil {
		_ = file.Close()
		t.Fatal("Open followed a symlink")
	}
}

// Writes within changeDelay make one Changed, a pending one is not pushed
// back, and an idle session has nothing due: no timer, no reads.
func TestDebounceAndIdle(t *testing.T) {
	t.Parallel()
	s := &fakeSession{}
	root := &tracked{id: "r", sess: s}
	f := &follower{root: root, children: map[string]*tracked{}}
	now := time.Now()
	if !f.nextDue().IsZero() {
		t.Fatal("an idle session has a timer")
	}
	f.wake(root, now)
	f.wake(root, now.Add(100*time.Millisecond))
	if due := f.nextDue(); !due.Equal(now.Add(changeDelay)) {
		t.Fatalf("due %v, want the first write + %v", due.Sub(now), changeDelay)
	}
	f.fire(now.Add(changeDelay - time.Millisecond))
	if n := s.changes(); n != 0 {
		t.Fatalf("Changed %d times before the delay", n)
	}
	f.fire(now.Add(changeDelay))
	if n := s.changes(); n != 1 {
		t.Fatalf("Changed %d times, want 1", n)
	}
	if !f.nextDue().IsZero() {
		t.Fatal("a timer is left after the Changed ran")
	}
	// While the end settles, a write pushes it back, at most to endBy.
	f.endAt, f.endBy = now.Add(endQuiet), now.Add(endSettleMax)
	f.wake(root, now.Add(endSettleMax-time.Millisecond))
	if !f.endAt.Equal(f.endBy) {
		t.Fatalf("end due %v, want capped at %v", f.endAt.Sub(now), endSettleMax)
	}
}

// Expect's transcript doesn't exist yet, nor its project store: the stream
// starts once Claude creates it.
func TestExpectStartsWhenTheTranscriptAppears(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s, err := Expect(e.cfg, e.repo, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if s.Transcript != e.transcript(e.repo, sessionID) || s.Dir != e.repo {
		t.Fatalf("session = %+v", s)
	}
	reported := make(chan string, 16)
	e.cfg.Report = func(line string) { reported <- line }
	f := follow(t, e.cfg, s, &fakeStarter{})
	// Follow watches the nearest existing ancestor (the Claude home's
	// parent) before it says it waits; then Claude creates the store.
	if line := <-reported; !strings.HasPrefix(line, "Waiting for Claude session "+sessionID) {
		t.Fatalf("reported %q, want the wait", line)
	}
	write(t, s.Transcript, userLine(e.repo, sessionID))
	_, sess := f.startedOnce(sessionID)
	changedAfter(t, sess, s.Transcript, userLine(e.repo, sessionID))
	if n := f.startCount(sessionID); n != 1 {
		t.Fatalf("started %d times, want once", n)
	}
}

// Subagent transcripts, there before Follow or created after, start child
// streams <root>:agent:<id> with the root as parent; the root's stream
// names them in Subagents, a child's names none.
func TestSubagentsAreChildSessions(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	path := e.transcript(e.repo, sessionID)
	subagents := filepath.Join(e.store(e.repo), sessionID, "subagents")
	write(t, path, userLine(e.repo, sessionID))
	write(t, filepath.Join(subagents, "agent-a1.jsonl"), userLine(e.repo, sessionID))
	s, err := Expect(e.cfg, e.repo, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s, &fakeStarter{})
	root, _ := f.startedOnce(sessionID)
	first, _ := f.startedOnce(sessionID + ":agent:a1")
	write(t, filepath.Join(subagents, "agent-a2.jsonl"), userLine(e.repo, sessionID))
	second, sess := f.startedOnce(sessionID + ":agent:a2")
	for _, c := range []sessionsource.Transcript{first, second} {
		if c.ParentSessionID != sessionID || c.Subagents != nil || c.CWD != e.repo {
			t.Fatalf("child = %+v", c)
		}
		if got := root.Subagents.ChildSessionID(strings.TrimPrefix(c.SessionID, sessionID+":agent:")); got != c.SessionID {
			t.Fatalf("root names %q, want the child stream %q", got, c.SessionID)
		}
	}
	changedAfter(t, sess, filepath.Join(subagents, "agent-a2.jsonl"), userLine(e.repo, sessionID))
	// Not subagent transcripts: ignored.
	write(t, filepath.Join(subagents, "notes.jsonl"), userLine(e.repo, sessionID))
	write(t, filepath.Join(subagents, "agent-a3.jsonl"), userLine(e.repo, sessionID))
	f.startedOnce(sessionID + ":agent:a3")
	if n := f.startCount(sessionID + ":agent:notes"); n != 0 {
		t.Fatalf("a non-subagent file started %d times", n)
	}
}

// Closing end ends the root and its subagents once the transcripts are
// quiet, flushes them with a deadline, stops them, and Follow returns nil.
func TestEndEndsAfterTheSettleAndFlushes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	path := e.transcript(e.repo, sessionID)
	write(t, path, userLine(e.repo, sessionID))
	write(t, filepath.Join(e.store(e.repo), sessionID, "subagents", "agent-a1.jsonl"), userLine(e.repo, sessionID))
	s, err := Expect(e.cfg, e.repo, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s, &fakeStarter{})
	_, root := f.startedOnce(sessionID)
	_, child := f.startedOnce(sessionID + ":agent:a1")
	closed := time.Now()
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(closed); took < endQuiet {
		t.Fatalf("ended %v after end closed, want the %v settle", took, endQuiet)
	}
	for name, sess := range map[string]*fakeSession{"root": root, "subagent": child} {
		if calls, deadline := sess.log(); calls != "ended,flush,stop" || !deadline {
			t.Errorf("%s: calls %q (flush deadline %v), want ended, a bounded flush, stop", name, calls, deadline)
		}
	}
}

// A final flush that never returns is given up after FinalFlush.
func TestHangingFinalFlushIsBounded(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.FinalFlush = 100 * time.Millisecond
	write(t, e.transcript(e.repo, sessionID), userLine(e.repo, sessionID))
	s, err := Expect(e.cfg, e.repo, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	hang := make(chan struct{})
	defer close(hang)
	f := follow(t, e.cfg, s, &fakeStarter{hang: hang})
	_, sess := f.startedOnce(sessionID)
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if calls, _ := sess.log(); calls != "ended,flush,stop" {
		t.Fatalf("calls %q, want ended, the flush given up, stop", calls)
	}
}

// Cancelling ctx stops every stream and ends none: they stay open.
func TestCancelOnlyStops(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	write(t, e.transcript(e.repo, sessionID), userLine(e.repo, sessionID))
	write(t, filepath.Join(e.store(e.repo), sessionID, "subagents", "agent-a1.jsonl"), userLine(e.repo, sessionID))
	s, err := Expect(e.cfg, e.repo, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s, &fakeStarter{})
	_, root := f.startedOnce(sessionID)
	_, child := f.startedOnce(sessionID + ":agent:a1")
	f.cancel()
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	for name, sess := range map[string]*fakeSession{"root": root, "subagent": child} {
		if calls, _ := sess.log(); calls != "stop" {
			t.Errorf("%s: calls %q, want only stop", name, calls)
		}
	}
}

// Follow needs a session from Locate or Expect.
func TestFollowRefusesAZeroSession(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	if err := Follow(t.Context(), e.cfg, Session{ID: sessionID}, &fakeStarter{}, nil); err == nil {
		t.Fatal("followed a session without a store")
	}
}

// An Agent call is described by its subagent type and description (else
// its prompt's first line); invalid agent IDs name no child.
func TestRootNamesItsSubagents(t *testing.T) {
	t.Parallel()
	const agentTool = "Agent"
	naming := subagentNaming("root")
	if got := naming.ChildSessionID("a1"); got != "root:agent:a1" {
		t.Fatalf("ChildSessionID(a1) = %q", got)
	}
	if got := naming.ChildSessionID("../x"); got != "" {
		t.Fatalf("ChildSessionID of an invalid agent ID = %q, want none", got)
	}
	for _, c := range []struct {
		tool, input, name, task string
	}{
		{agentTool, `{"description":"List the repo files","subagent_type":"general-purpose","prompt":"List every file.","run_in_background":true}`, "general-purpose", "List the repo files"},
		{agentTool, `{"subagent_type":"Explore","prompt":"  Find the tests.\nReport them."}`, "Explore", "Find the tests."},
		{"Task", `{"prompt":"` + strings.Repeat("x", 300) + `"}`, "Task", strings.Repeat("x", maxTaskRunes-1) + "…"},
		{"Read", `{"file_path":"/x"}`, "Read", ""},
		{agentTool, `not json`, agentTool, ""},
	} {
		name, task := naming.Describe(c.tool, json.RawMessage(c.input))
		if name != c.name || task != c.task {
			t.Errorf("Describe(%s, %s) = %q, %q; want %q, %q", c.tool, c.input, name, task, c.name, c.task)
		}
	}
}

// errorIs fails unless err wraps want.
func errorIs(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s: err = %v, want %v", what, err, want)
	}
}
