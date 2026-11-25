package pi

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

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
	fail     error         // when set, every Start fails with it
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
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

func (f *fakeStarter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.starts)
}

// waitLimit bounds waitFor: what it waits for comes at once on an idle
// machine, so the limit only says when to give up; under -race on a loaded
// machine (a full check beside other builds) 5 s was seen to run out.
const waitLimit = 30 * time.Second

// waitFor polls cond until it holds, failing after waitLimit.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// reports collects Config.Report lines.
type reports struct {
	mu    sync.Mutex
	lines []string
}

func (r *reports) add(line string) { r.mu.Lock(); r.lines = append(r.lines, line); r.mu.Unlock() }

// count is how many lines contain s.
func (r *reports) count(s string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, l := range r.lines {
		if strings.Contains(l, s) {
			n++
		}
	}
	return n
}

// find is the first line containing s, or "".
func (r *reports) find(s string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, l := range r.lines {
		if strings.Contains(l, s) {
			return l
		}
	}
	return ""
}

// followEnv is a temporary Pi home and checkout, with a Config reporting
// into reports.
type followEnv struct {
	repo, home string
	cfg        Config
	reports    *reports
}

func newFollowEnv(t *testing.T) *followEnv {
	t.Helper()
	e := &followEnv{repo: realDir(t), home: t.TempDir(), reports: &reports{}}
	e.cfg = Config{Repo: e.repo, PiHome: e.home, Report: e.reports.add}
	return e
}

// following is a running Follow.
type following struct {
	t       *testing.T
	starter *fakeStarter
	cancel  context.CancelFunc
	end     chan struct{}
	done    chan error
}

// follow runs Follow on s with cfg until the test ends.
func follow(t *testing.T, cfg Config, s Session) *following {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &following{t: t, starter: &fakeStarter{}, cancel: cancel, end: make(chan struct{}), done: make(chan error, 1)}
	go func() { f.done <- Follow(ctx, cfg, s, f.starter, f.end) }()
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
	waitFor(f.t, id+" to start", func() bool { ts, _ := f.starter.started(id); return len(ts) > 0 })
	ts, ss := f.starter.started(id)
	return ts[0], ss[0]
}

// appendLines appends lines to path.
func appendLines(t *testing.T, path string, lines ...string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range lines {
		if _, err := file.WriteString(l + "\n"); err != nil {
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

// existingID is the session ID of followEnv.existing's file.
const existingID = "0199-aaaa"

// existing writes a session file in the checkout's folder and expects it.
func (e *followEnv) existing(t *testing.T) Session {
	t.Helper()
	path := writeSession(t, e.home, "", e.repo, "s.jsonl", existingID, time.Now())
	s, err := Expect(e.cfg, e.repo, path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A new session's folder and file don't exist yet: Follow waits for both,
// starts the stream once the header is written, and on end ends, flushes
// and stops it.
func TestFollowWaitsForTheFolderAndFile(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo, "")
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	waitFor(t, "the waiting report", func() bool { return e.reports.count("Waiting for Pi session file "+s.File) == 1 })
	if _, err := os.Stat(filepath.Join(e.home, sessionsFolder)); !os.IsNotExist(err) {
		t.Fatalf("Follow created the sessions folder: %v", err)
	}
	writeSession(t, e.home, "", e.repo, filepath.Base(s.File), "0199-ffff", time.Now())
	tr, sess := f.startedOnce("0199-ffff")
	if tr.Agent != "Pi" || tr.CWD != e.repo || tr.FormatTag != formatEdits || tr.Edits == nil || tr.NewAdapter == nil || tr.NewAdapter() == nil {
		t.Fatalf("transcript = %+v", tr)
	}
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if calls, deadline := sess.log(); calls != "ended,flush,stop" || !deadline {
		t.Errorf("calls %q (flush deadline %v), want ended, a bounded flush, stop", calls, deadline)
	}
	if e.reports.count("Streaming Pi session 0199-ffff") != 1 || e.reports.count("Pi session 0199-ffff ended") != 1 {
		t.Errorf("reports = %q", e.reports.lines)
	}
}

// An existing file (--session, --continue) starts at once, without a write,
// and its stream reads the file.
func TestFollowStartsAnExistingSessionAtOnce(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s := e.existing(t)
	f := follow(t, e.cfg, s)
	tr, _ := f.startedOnce(existingID)
	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if data, err := io.ReadAll(file); err != nil || !strings.Contains(string(data), `"id":"0199-aaaa"`) {
		t.Fatalf("the stream read %q, %v", data, err)
	}
}

func TestFollowChangedOnWrite(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s := e.existing(t)
	f := follow(t, e.cfg, s)
	_, sess := f.startedOnce(existingID)
	waitFor(t, "the initial Changed", func() bool { return sess.changes() > 0 })
	for range 2 {
		base := sess.changes()
		appendLines(t, s.File, userEntry("u2", "u1", "more"))
		waitFor(t, "Changed after a write", func() bool { return sess.changes() > base })
	}
}

// Cancelling ctx only stops the stream: it stays open for a resume.
func TestFollowStopsWithoutEndingOnCancel(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	f := follow(t, e.cfg, e.existing(t))
	_, sess := f.startedOnce(existingID)
	f.cancel()
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if calls, _ := sess.log(); calls != "stop" {
		t.Fatalf("calls %q, want only stop", calls)
	}
}

func TestFollowReportsNoFile(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo, "")
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if e.reports.count("was not written; nothing was streamed") != 1 {
		t.Fatalf("reports = %q", e.reports.lines)
	}
}

// refusedOnce follows s, runs write (if any) once Follow runs, waits for a
// report containing want, writes more lines, ends, and checks that nothing
// started and want was reported once.
func refusedOnce(t *testing.T, e *followEnv, s Session, write func(), want string) {
	t.Helper()
	f := follow(t, e.cfg, s)
	if write != nil {
		write()
	}
	waitFor(t, "the report "+want, func() bool { return e.reports.count(want) > 0 })
	for range 3 {
		appendLines(t, s.File, userEntry("u1", "", "hi"))
	}
	// The end settle reads the file again after those writes.
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if n := e.reports.count(want); n != 1 {
		t.Fatalf("reported %q %d times: %q", want, n, e.reports.lines)
	}
	if line := e.reports.find(want); !strings.HasPrefix(line, NotStreaming) {
		t.Fatalf("refusal %q does not start with NotStreaming", line)
	}
	if e.reports.count("was not written") != 0 || e.reports.count("was refused (see above)") != 1 {
		t.Fatalf("the end does not say the file was refused: %q", e.reports.lines)
	}
}

// A first line that is not a session header is reported once and never
// streamed.
func TestFollowReportsABadHeader(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo, "")
	if err != nil {
		t.Fatal(err)
	}
	refusedOnce(t, e, s, func() {
		if err := os.MkdirAll(filepath.Dir(s.File), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(s.File, []byte(`{"type":"message"}`+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}, "is not a Pi session header")
}

// A new file whose header says it ran outside the checkout is not streamed.
func TestFollowRefusesASessionOutsideTheCheckout(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo, "")
	if err != nil {
		t.Fatal(err)
	}
	refusedOnce(t, e, s, func() {
		writeSession(t, e.home, folderName(e.repo), "/elsewhere", filepath.Base(s.File), "0199-eeee", time.Now())
	}, "Not streaming Pi session 0199-eeee ("+s.File+"): it ran in /elsewhere, outside "+e.repo+".")
}

// A file that names another session than the one located is not streamed.
func TestFollowRefusesAnotherSessionsHeader(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s := e.existing(t)
	writeSession(t, e.home, "", e.repo, filepath.Base(s.File), "0199-bbbb", time.Now())
	refusedOnce(t, e, s, nil, "its header names session 0199-bbbb, not "+existingID+".")
}

// Other files in the session folder are never read and change nothing.
func TestFollowIgnoresOtherFiles(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s := e.existing(t)
	f := follow(t, e.cfg, s)
	_, sess := f.startedOnce(existingID)
	waitFor(t, "the initial Changed", func() bool { return sess.changes() > 0 })
	base := sess.changes()
	writeSession(t, e.home, "", e.repo, "other.jsonl", "0199-bbbb", time.Now())
	time.Sleep(2 * trigger.DefaultDebounce)
	if n := f.starter.count(); n != 1 {
		t.Fatalf("started %d streams, want 1", n)
	}
	if n := sess.changes(); n != base {
		t.Fatalf("%d Changed calls after another file's write, want %d", n, base)
	}
}

func TestFollowRefusesAZeroSession(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	err := Follow(t.Context(), e.cfg, Session{}, &fakeStarter{}, nil)
	if err == nil || !strings.Contains(err.Error(), "Follow needs a session from Expect or Locate") {
		t.Fatalf("Follow(Session{}) = %v", err)
	}
}

// A file whose stream can't start is refused: the end says so, not that
// the file was never written.
func TestFollowReportsAStartFailure(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s := e.existing(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	end := make(chan struct{})
	close(end)
	if err := Follow(ctx, e.cfg, s, &fakeStarter{fail: errors.New("state locked")}, end); err != nil {
		t.Fatal(err)
	}
	if e.reports.count(NotStreaming+" "+existingID+": cannot start its stream: state locked") != 1 {
		t.Fatalf("reports = %q", e.reports.lines)
	}
	if e.reports.count("was not written") != 0 || e.reports.count("was refused (see above)") != 1 {
		t.Fatalf("the end does not say the file was refused: %q", e.reports.lines)
	}
}
