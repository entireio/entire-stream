package claude

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

func TestMain(m *testing.M) {
	forwardTimeout = 5 * time.Second // hook deliveries must not flake on a loaded machine
	os.Exit(m.Run())
}

// userLine is a real Claude transcript line that the adapter turns into a
// record.
const userLine = `{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"I need to revert a change to my last commit message"},"uuid":"55d2b925-6228-4ab1-9a5f-9c31fb9f4a29","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}` + "\n"

const (
	agentIDField         = "agent_id"
	transcriptPathField  = "transcript_path"
	agentTranscriptField = "agent_transcript_path"
)

// endedFlushedStopped is the calls of a session Claude ended, as Run
// leaves it when its context ends.
const endedFlushedStopped = "ended,flush,stop"

// fakeSession records what the agent package asks of one started session.
type fakeSession struct {
	mu      sync.Mutex
	changed int
	ended   []string
	stopped int
	calls   []string // "ended", "flush", "stop", in order
	// flushDeadline: Flush had a context with a deadline.
	flushDeadline bool
	hang          chan struct{} // non-nil: Flush blocks until it is closed, ignoring its context
}

func (s *fakeSession) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *fakeSession) Ended() {
	s.mu.Lock()
	s.ended = append(s.ended, "ended")
	s.calls = append(s.calls, "ended")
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

func (s *fakeSession) Stop() {
	s.mu.Lock()
	s.stopped++
	s.calls = append(s.calls, "stop")
	s.mu.Unlock()
}

func (s *fakeSession) state() (changed int, ended []string, stopped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed, append([]string(nil), s.ended...), s.stopped
}

func (s *fakeSession) log() (calls string, deadline bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, ","), s.flushDeadline
}

// fakeStarter records every Start.
type fakeStarter struct {
	hang     chan struct{} // given to every session's Flush
	gate     chan struct{} // non-nil: Start waits until it is closed
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	if f.gate != nil {
		<-f.gate
	}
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

// reports collects Report lines.
type reports struct {
	mu    sync.Mutex
	lines []string
}

func (r *reports) add(s string) { r.mu.Lock(); r.lines = append(r.lines, s); r.mu.Unlock() }

func (r *reports) count(substr string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, l := range r.lines {
		if strings.Contains(l, substr) {
			n++
		}
	}
	return n
}

// harness runs Run against a temporary Claude home.
type harness struct {
	t        *testing.T
	home     string
	repo     string
	project  string // the checkout's Claude project directory
	env      string // the ENTIRE_LIVE value
	starter  *fakeStarter
	reports  *reports
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessWith(t, Config{}, &fakeStarter{})
}

// newHarnessWith runs Run with cfg's FinalFlush and starter.
func newHarnessWith(t *testing.T, cfg Config, starter *fakeStarter) *harness {
	t.Helper()
	return newHarnessAt(t, t.TempDir(), cfg, starter)
}

// newHarnessAt runs Run with the Claude home and checkout under base (so a
// second harness on the same base is a restarted observer), cfg's
// FinalFlush, HookState and Active, and starter.
func newHarnessAt(t *testing.T, base string, cfg Config, starter *fakeStarter) *harness {
	t.Helper()
	h := &harness{
		t: t, home: filepath.Join(base, "claude-home"), repo: filepath.Join(base, "my repo"),
		starter: starter, reports: &reports{}, done: make(chan error, 1),
	}
	// The observer's encoding: every non-alphanumeric becomes '-'.
	h.project = filepath.Join(h.home, "projects", nonAlphanumeric.ReplaceAllString(h.repo, "-"))
	if err := os.MkdirAll(h.project, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	ready := make(chan string, 1)
	go func() {
		h.done <- Run(ctx, Config{Repo: h.repo, ClaudeHome: h.home, Ready: func(env string) { ready <- env }, Report: h.reports.add, FinalFlush: cfg.FinalFlush, HookState: cfg.HookState, Active: cfg.Active}, h.starter)
	}()
	select {
	case h.env = <-ready:
	case err := <-h.done:
		t.Fatalf("Run returned before Ready: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run never became ready")
	}
	t.Cleanup(func() { h.stop() })
	return h
}

// stop cancels Run and waits for it; Run must return nil.
func (h *harness) stop() {
	h.stopOnce.Do(func() {
		h.cancel()
		select {
		case err := <-h.done:
			if err != nil {
				h.t.Errorf("Run returned %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			h.t.Error("Run did not return after cancel")
		}
	})
}

func (h *harness) transcript(id string) string { return filepath.Join(h.project, id+".jsonl") }

func (h *harness) agentTranscript(id, agent string) string {
	return filepath.Join(h.project, id, "subagents", "agent-"+agent+".jsonl")
}

// hook delivers a Claude hook payload through HandleHook, as
// `entire live hook` does.
func (h *harness) hook(event, id string, extra map[string]string) {
	h.t.Helper()
	payload := map[string]string{"session_id": id, transcriptPathField: h.transcript(id), "cwd": h.repo, "hook_event_name": event, "prompt": "PRIVATE"}
	for k, v := range extra {
		payload[k] = v
	}
	data, err := json.Marshal(payload)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := HandleHook(context.Background(), strings.NewReader(string(data)), h.env); err != nil {
		h.t.Fatalf("%s hook: %v", event, err)
	}
}

// appendLine appends userLine to path, creating it and its directories.
func appendLine(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(userLine); err != nil {
		t.Fatal(err)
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

// startedOnce waits for id's first Start and returns it.
func (h *harness) startedOnce(id string) (sessionsource.Transcript, *fakeSession) {
	h.t.Helper()
	eventually(h.t, id+" to start", func() bool { ts, _ := h.starter.started(id); return len(ts) > 0 })
	ts, ss := h.starter.started(id)
	return ts[0], ss[0]
}

func (h *harness) startCount(id string) int {
	ts, _ := h.starter.started(id)
	return len(ts)
}

// changedAfter appends a line to path and waits for s to see a Changed.
func changedAfter(t *testing.T, s *fakeSession, path string) {
	t.Helper()
	before, _, _ := s.state()
	appendLine(t, path)
	eventually(t, "Changed after a write", func() bool { n, _, _ := s.state(); return n > before })
}

func TestSessionStartsOnceChangesAndEnds(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	const id = "s1"
	// SessionStart comes before Claude writes the transcript: nothing to
	// start yet. The transcript's creation starts it.
	h.hook(hookSessionStart, id, nil)
	h.hook(hookUserPromptSubmit, id, nil)
	appendLine(t, h.transcript(id))
	tr, s := h.startedOnce(id)
	if tr.Agent != "Claude Code" || tr.CWD != h.repo || tr.ParentSessionID != "" || tr.NewAdapter == nil || tr.Open == nil {
		t.Fatalf("transcript = %+v", tr)
	}
	changedAfter(t, s, h.transcript(id))
	h.hook(hookStop, id, nil)
	h.hook(hookUserPromptSubmit, id, nil)
	changedAfter(t, s, h.transcript(id))
	h.hook(hookSessionEnd, id, nil)
	eventually(t, "Ended", func() bool { _, ended, _ := s.state(); return len(ended) > 0 })
	changes, _, _ := s.state()
	h.hook(hookSessionEnd, id, nil) // a retried hook
	h.hook(hookStop, id, nil)       // a late one
	// A write after the end is not reported; the Changed it would cause
	// would show up within a debounce.
	appendLine(t, h.transcript(id))
	time.Sleep(3 * changeDelay)
	h.stop()
	if n, _, _ := s.state(); n != changes {
		t.Fatalf("Changed %d times after the end", n-changes)
	}
	if n := h.startCount(id); n != 1 {
		t.Fatalf("started %d times, want 1", n)
	}
	if _, ended, _ := s.state(); len(ended) != 1 || ended[0] != "ended" {
		t.Fatalf("ended = %v, want [ended]", ended)
	}
}

func TestExistingTranscriptStartsOnHook(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	const id = "s2"
	appendLine(t, h.transcript(id)) // written before any hook: not opted in
	appendLine(t, h.transcript("other"))
	h.hook(hookUserPromptSubmit, id, nil) // the observer started mid-session
	_, s := h.startedOnce(id)
	changedAfter(t, s, h.transcript(id))
	// The unopted session's write came before ours, so it was handled.
	appendLine(t, h.transcript("other"))
	changedAfter(t, s, h.transcript(id))
	if n := h.startCount("other"); n != 0 {
		t.Fatalf("a session without opt-in started %d times", n)
	}
}

// Cancelling stops every session. Sessions Claude ended (SessionEnd received,
// settled or not) are ended, flushed with a deadline, then stopped; the
// others are never ended.
func TestCancelStopsSessionsAndFlushesEnded(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	for _, id := range []string{"live", "pending", "settled"} {
		appendLine(t, h.transcript(id))
		h.hook(hookSessionStart, id, nil)
	}
	appendLine(t, h.agentTranscript("live", "x1"))
	_, live := h.startedOnce("live")
	_, pending := h.startedOnce("pending")
	_, settled := h.startedOnce("settled")
	_, child := h.startedOnce("live:agent:x1")
	h.hook(hookSessionEnd, "settled", nil)
	eventually(t, "the settled end", func() bool { _, ended, _ := settled.state(); return len(ended) == 1 })
	h.hook(hookSessionEnd, "pending", nil) // cancelled before it settles
	h.hook(hookStop, "pending", nil)       // handled after the SessionEnd
	eventually(t, "the pending hooks", func() bool { n, _, _ := pending.state(); return n > 0 })
	h.stop()
	if calls, deadline := pending.log(); calls != endedFlushedStopped || !deadline {
		t.Errorf("pending: calls %q, flush deadline %v; want ended,flush,stop with a deadline", calls, deadline)
	}
	// The settled one was flushed when it ended (until its close is acked),
	// and perhaps again by the final flush.
	if calls, _ := settled.log(); !strings.HasPrefix(calls, "ended,flush,") || !strings.HasSuffix(calls, ",stop") {
		t.Errorf("settled: calls %q, want ended, flush, then stop", calls)
	}
	for name, s := range map[string]*fakeSession{"live": live, "child": child} {
		if calls, _ := s.log(); calls != "stop" {
			t.Errorf("%s: calls %q, want only stop", name, calls)
		}
	}
}

// Hooks the receiver accepted (202) before Run's context ended are still
// handled: a SessionEnd queued behind others ends its session and the final
// flush sends its session.close.
func TestAcceptedHooksAreHandledAfterCancel(t *testing.T) {
	t.Parallel()
	gate := make(chan struct{})
	h := newHarnessWith(t, Config{}, &fakeStarter{gate: gate})
	appendLine(t, h.transcript("s"))
	h.hook(hookSessionStart, "s", nil) // the loop waits in Start
	for range 10 {
		h.hook(hookUserPromptSubmit, "s", nil)
	}
	h.hook(hookSessionEnd, "s", nil)
	h.cancel()
	close(gate)
	h.stop()
	_, s := h.startedOnce("s")
	if calls, deadline := s.log(); calls != endedFlushedStopped || !deadline {
		t.Fatalf("calls %q, flush deadline %v; want ended,flush,stop: the queued SessionEnd handled", calls, deadline)
	}
}

// A final flush that never returns doesn't keep Run from returning.
func TestHangingFinalFlushIsBounded(t *testing.T) {
	t.Parallel()
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	h := newHarnessWith(t, Config{FinalFlush: 200 * time.Millisecond}, &fakeStarter{hang: hang})
	appendLine(t, h.transcript("s"))
	h.hook(hookSessionEnd, "s", nil)
	_, s := h.startedOnce("s")
	start := time.Now()
	h.stop()
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("Run took %v to return", took)
	}
	if calls, _ := s.log(); calls != endedFlushedStopped {
		t.Fatalf("calls %q", calls)
	}
	if h.reports.count("Gave up sending") != 1 {
		t.Fatalf("reports = %v", h.reports.lines)
	}
}

func TestSubagentsAreChildSessions(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	const id = "root"
	appendLine(t, h.transcript(id))
	appendLine(t, h.agentTranscript(id, "early")) // before opt-in: found by discovery
	h.hook(hookSessionStart, id, nil)
	_, rootSession := h.startedOnce(id)
	early, earlySession := h.startedOnce(id + ":agent:early")
	if early.ParentSessionID != id || early.Agent != "Claude Code" {
		t.Fatalf("early child = %+v", early)
	}

	h.hook(hookSubagentStart, id, map[string]string{agentIDField: "late", "agent_type": "Explore"})
	appendLine(t, h.agentTranscript(id, "late"))
	late, lateSession := h.startedOnce(id + ":agent:late")
	if late.ParentSessionID != id {
		t.Fatalf("late child = %+v", late)
	}
	changedAfter(t, lateSession, h.agentTranscript(id, "late"))
	h.hook(hookSubagentStop, id, map[string]string{agentIDField: "late", agentTranscriptField: h.agentTranscript(id, "late")})

	// The root ends: the child that reported its stop ends with it; the one
	// that didn't is stopped (its stream stays open).
	h.hook(hookSessionEnd, id, nil)
	// The root's Ended comes before its children are handled; the report
	// comes after.
	eventually(t, "root ended", func() bool { return h.reports.count("Claude session "+id+" ended") == 1 })
	if _, ended, _ := rootSession.state(); len(ended) != 1 {
		t.Fatalf("root ended %v, want once", ended)
	}
	if _, ended, _ := lateSession.state(); len(ended) != 1 {
		t.Fatalf("stopped child ended %v, want once", ended)
	}
	if _, ended, stopped := earlySession.state(); len(ended) != 0 || stopped != 1 {
		t.Fatalf("running child: ended %v, stopped %d; want stopped, not ended", ended, stopped)
	}
	if h.reports.count("did not report its end") != 1 {
		t.Fatalf("reports = %v", h.reports.lines)
	}
}

func TestResumedSessionStartsAgain(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	const id = "resumed"
	appendLine(t, h.transcript(id))
	appendLine(t, h.agentTranscript(id, "done"))
	h.hook(hookSessionStart, id, nil)
	_, first := h.startedOnce(id)
	_, child := h.startedOnce(id + ":agent:done")
	h.hook(hookSubagentStop, id, map[string]string{agentIDField: "done"})
	h.hook(hookSessionEnd, id, nil)
	eventually(t, "Ended", func() bool { _, ended, _ := first.state(); return len(ended) == 1 })

	h.hook(hookSessionStart, id, nil) // claude --resume
	eventually(t, "a second start", func() bool { return h.startCount(id) == 2 })
	_, ss := h.starter.started(id)
	if _, _, stopped := first.state(); stopped != 1 {
		t.Fatalf("the ended stream was stopped %d times after its replacement started, want 1", stopped)
	}
	changedAfter(t, ss[1], h.transcript(id))
	// The ended subagent stays ended: nothing resumes it.
	if n := h.startCount(id + ":agent:done"); n != 1 {
		t.Fatalf("ended subagent started %d times, want 1", n)
	}
	if _, ended, _ := child.state(); len(ended) != 1 {
		t.Fatalf("subagent ended %v", ended)
	}
}

func TestRefusedAndReportedOnce(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	raw, token, _ := strings.Cut(h.env, "#")
	post := func(auth, origin, body string) int {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, raw, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Error(err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
		return resp.StatusCode
	}
	event := func(repo, id, path string) string {
		data, err := json.Marshal(hookEvent{Repo: repo, SessionID: id, Transcript: path, Kind: hookSessionStart})
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	appendLine(t, h.transcript("ok"))
	valid := event(h.repo, "ok", h.transcript("ok"))
	for _, tc := range []struct {
		name, auth, origin, body string
		want                     int
	}{
		{"no opt-in", "", "", valid, http.StatusForbidden},
		{"stale token", "Bearer " + strings.Repeat("0", 64), "", valid, http.StatusForbidden},
		{"browser page", "Bearer " + token, "http://evil.test", valid, http.StatusForbidden},
		{"other checkout", "Bearer " + token, "", event("/elsewhere", "ok", h.transcript("ok")), http.StatusBadRequest},
		{"other checkout again", "Bearer " + token, "", event("/elsewhere", "ok", h.transcript("ok")), http.StatusBadRequest},
	} {
		if got := post(tc.auth, tc.origin, tc.body); got != tc.want {
			t.Errorf("%s: HTTP %d, want %d", tc.name, got, tc.want)
		}
	}
	// Accepted by the receiver, refused by the loop: never started.
	for range 2 {
		h.hook(hookSessionStart, "../escape", nil)
		h.hook(hookSessionStart, "elsewhere", map[string]string{transcriptPathField: "/tmp/elsewhere.jsonl"})
		h.hook(hookSubagentStart, "ok", map[string]string{agentIDField: "a1", agentTranscriptField: "/tmp/agent-a1.jsonl"})
	}
	// A symlinked transcript is refused.
	target := filepath.Join(t.TempDir(), "real.jsonl")
	appendLine(t, target)
	if err := os.Symlink(target, h.transcript("linked")); err != nil {
		t.Fatal(err)
	}
	h.hook(hookSessionStart, "linked", nil)
	h.hook(hookUserPromptSubmit, "linked", nil)
	// The subagent hook above opted "ok" in. Every hook above was accepted
	// (202), so Run handles it before returning, even when stop comes first.
	h.hook(hookStop, "ok", nil)
	h.startedOnce("ok")
	eventually(t, "the refusal report", func() bool { return h.reports.count("Refused a hook event") == 1 })
	h.stop()
	for substr, want := range map[string]int{
		"Refused a hook event": 1,
		"Refused a hook from \"/elsewhere\": outside the checkout": 1,
		"invalid session ID":        1,
		"not in this checkout":      1,
		"invalid agent ID":          1,
		"symlinks are refused":      1,
		"Streaming Claude session ": 2, // ok, linked (opted in, but never started)
	} {
		if got := h.reports.count(substr); got != want {
			t.Errorf("reports with %q: %d, want %d (%v)", substr, got, want, h.reports.lines)
		}
	}
	for _, id := range []string{"elsewhere", "linked", "ok:agent:a1"} {
		if n := h.startCount(id); n != 0 {
			t.Errorf("%s started %d times", id, n)
		}
	}
}

func TestTranscriptOpensReadOnlyWithClaudeAdapter(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	const id = "adapter"
	appendLine(t, h.transcript(id))
	h.hook(hookSessionStart, id, nil)
	tr, _ := h.startedOnce(id)
	f, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil || string(data) != userLine {
		t.Fatalf("read %q, %v", data, err)
	}
	if _, err := f.WriteString("x"); err == nil {
		t.Fatal("the transcript was opened writable")
	}
	records := tr.NewAdapter().Feed(data)
	if len(records) == 0 {
		t.Fatal("the Claude adapter returned no records for a user line")
	}
	// Open refuses a transcript replaced by a symlink.
	target := filepath.Join(t.TempDir(), "real.jsonl")
	appendLine(t, target)
	if err := os.Remove(h.transcript(id)); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, h.transcript(id)); err != nil {
		t.Fatal(err)
	}
	if f, err := tr.Open(); err == nil {
		_ = f.Close()
		t.Fatal("Open followed a symlink")
	}
}

// Idle sessions have no timers: once the debounced Changed and a settled end
// ran, nothing is due. Burst coalescing: wakes within the delay make one
// Changed, and a pending one is not pushed back.
func TestDebounceAndIdle(t *testing.T) {
	t.Parallel()
	s := &fakeSession{}
	r := &session{id: "r", sess: s, children: map[string]*session{}}
	a := &agent{ctx: t.Context(), roots: map[string]*session{"r": r}}
	now := time.Now()
	if !a.nextDue().IsZero() {
		t.Fatal("an idle session has a timer")
	}
	a.wake(r, now)
	a.wake(r, now.Add(100*time.Millisecond))
	if due := a.nextDue(); !due.Equal(now.Add(changeDelay)) {
		t.Fatalf("due %v, want the first wake + %v", due.Sub(now), changeDelay)
	}
	a.fire(now.Add(changeDelay))
	if n, _, _ := s.state(); n != 1 {
		t.Fatalf("Changed %d times, want 1", n)
	}
	if !a.nextDue().IsZero() {
		t.Fatal("a timer is left after the Changed ran")
	}
	// A SessionEnd settles: writes push it back up to endSettleMax.
	r.endAt, r.endBy = now.Add(endQuiet), now.Add(endSettleMax)
	a.wake(r, now.Add(endSettleMax-time.Millisecond))
	if !r.endAt.Equal(r.endBy) {
		t.Fatalf("end due %v, want capped at %v", r.endAt.Sub(now), endSettleMax)
	}
	project, err := projectStore(t.TempDir(), "/repo")
	if err != nil {
		t.Fatal(err)
	}
	if a.watch, err = newDirectoryWatch(project); err != nil {
		t.Fatal(err)
	}
	defer a.watch.close()
	a.bySubagents, a.reported, a.cfg.Report, a.state = map[*store]*session{}, map[string]bool{}, func(string) {}, &hookState{}
	r.subagents = &store{}
	a.end(r)
	if _, ended, _ := s.state(); len(ended) != 1 || !a.nextDue().IsZero() {
		t.Fatalf("ended %v, due %v; want ended and nothing due", ended, a.nextDue())
	}
}

func TestHandleHookForwardsIdentityOnly(t *testing.T) {
	t.Parallel()
	got := make(chan hookEvent, 8)
	refused := make(chan string, 1)
	handler := hookHandler(strings.Repeat("a", 64), newCheckout("/repo"), got, refused)
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	ln := listenLoopback(t)
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()
	defer srv.Close()
	endpoint := "http://" + ln.Addr().String() + HookPath + "#" + strings.Repeat("a", 64)

	if err := HandleHook(t.Context(), errReader{}, ""); err != nil {
		t.Fatalf("not opted in: %v (stdin must not be read)", err)
	}
	payload := `{"session_id":"p","cwd":"/repo","transcript_path":"/t/p.jsonl","hook_event_name":"StopFailure","agent_id":"a","agent_transcript_path":"/t/p/subagents/agent-a.jsonl","last_assistant_message":"PRIVATE"}`
	if err := HandleHook(t.Context(), strings.NewReader(payload), endpoint); err != nil {
		t.Fatal(err)
	}
	e := <-got
	if e.Kind != hookSubagentStop || e.AgentID != "a" || e.SessionID != "p" {
		t.Fatalf("event = %+v", e)
	}
	// A subagent's own Stop must not reach the parent.
	if err := HandleHook(t.Context(), strings.NewReader(`{"session_id":"p","cwd":"/repo","transcript_path":"/t/p.jsonl","hook_event_name":"Stop","agent_id":"a"}`), endpoint); err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatal("forwarded a subagent's Stop as the parent's")
	}
	if err := HandleHook(t.Context(), strings.NewReader(payload), "http://example.com"+HookPath+"#"+strings.Repeat("a", 64)); err == nil {
		t.Fatal("sent a hook to a non-loopback address")
	}
}

func listenLoopback(t *testing.T) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("stdin read") }

// A root's stream links the subagents it launches: the child session it
// names is the child stream started for that agent, and an Agent call is
// described by its subagent type and description (else its prompt's first
// line). A subagent's stream links none.
func TestRootNamesItsSubagents(t *testing.T) {
	t.Parallel()
	const agentTool = "Agent"
	h := newHarness(t)
	const id = "root"
	appendLine(t, h.transcript(id))
	appendLine(t, h.agentTranscript(id, "a1"))
	h.hook(hookSessionStart, id, nil)
	root, _ := h.startedOnce(id)
	child, _ := h.startedOnce(id + ":agent:a1")
	if root.Subagents == nil || child.Subagents != nil {
		t.Fatalf("Subagents: root %v, child %v; want the root's only", root.Subagents, child.Subagents)
	}
	if got := root.Subagents.ChildSessionID("a1"); got != child.SessionID {
		t.Fatalf("ChildSessionID(a1) = %q, want the child stream's %q", got, child.SessionID)
	}
	if got := root.Subagents.ChildSessionID("../x"); got != "" {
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
		name, task := root.Subagents.Describe(c.tool, json.RawMessage(c.input))
		if name != c.name || task != c.task {
			t.Errorf("Describe(%s, %s) = %q, %q; want %q, %q", c.tool, c.input, name, task, c.name, c.task)
		}
	}
}
