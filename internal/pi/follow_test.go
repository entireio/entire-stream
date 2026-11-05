package pi

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/followtest"
	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// The shared fakes, under the names these tests use.
type (
	fakeSession = followtest.Session
	fakeStarter = followtest.Starter
	reports     = followtest.Reports
)

var waitFor = followtest.WaitFor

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
	e.cfg = Config{Repo: e.repo, PiHome: e.home, Report: e.reports.Add}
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
	waitFor(f.t, id+" to start", func() bool { ts, _ := f.starter.Started(id); return len(ts) > 0 })
	ts, ss := f.starter.Started(id)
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
	waitFor(t, "the waiting report", func() bool { return e.reports.Count("Waiting for Pi session file "+s.File) == 1 })
	if _, err := os.Stat(filepath.Join(e.home, sessionsFolder)); !os.IsNotExist(err) {
		t.Fatalf("Follow created the sessions folder: %v", err)
	}
	writeSession(t, e.home, "", e.repo, filepath.Base(s.File), "0199-ffff", time.Now())
	tr, sess := f.startedOnce("0199-ffff")
	if tr.Agent != "Pi" || tr.CWD != e.repo || tr.NewAdapter == nil || tr.NewAdapter() == nil {
		t.Fatalf("transcript = %+v", tr)
	}
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if calls, deadline := sess.Log(); calls != "ended,flush,stop" || !deadline {
		t.Errorf("calls %q (flush deadline %v), want ended, a bounded flush, stop", calls, deadline)
	}
	if e.reports.Count("Streaming Pi session 0199-ffff") != 1 || e.reports.Count("Pi session 0199-ffff ended") != 1 {
		t.Errorf("reports = %q", e.reports.String())
	}
}

// An existing file (attach, --continue) starts at once, without a write,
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
	waitFor(t, "the initial Changed", func() bool { return sess.Changes() > 0 })
	for range 2 {
		base := sess.Changes()
		appendLines(t, s.File, userEntry("u2", "u1", "more"))
		waitFor(t, "Changed after a write", func() bool { return sess.Changes() > base })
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
	if calls, _ := sess.Log(); calls != "stop" {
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
	if n := f.starter.Count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if e.reports.Count("was not written; nothing was streamed") != 1 {
		t.Fatalf("reports = %q", e.reports.String())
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
	waitFor(t, "the report "+want, func() bool { return e.reports.Count(want) > 0 })
	for range 3 {
		appendLines(t, s.File, userEntry("u1", "", "hi"))
	}
	// The end settle reads the file again after those writes.
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.Count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if n := e.reports.Count(want); n != 1 {
		t.Fatalf("reported %q %d times: %q", want, n, e.reports.String())
	}
	if line := e.reports.Find(want); !strings.HasPrefix(line, NotStreaming) {
		t.Fatalf("refusal %q does not start with NotStreaming", line)
	}
	if e.reports.Count("was not written") != 0 || e.reports.Count("was refused (see above)") != 1 {
		t.Fatalf("the end does not say the file was refused: %q", e.reports.String())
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
	waitFor(t, "the initial Changed", func() bool { return sess.Changes() > 0 })
	base := sess.Changes()
	writeSession(t, e.home, "", e.repo, "other.jsonl", "0199-bbbb", time.Now())
	time.Sleep(2 * trigger.DefaultDebounce)
	if n := f.starter.Count(); n != 1 {
		t.Fatalf("started %d streams, want 1", n)
	}
	if n := sess.Changes(); n != base {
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
	if err := Follow(ctx, e.cfg, s, &fakeStarter{Fail: errors.New("state locked")}, end); err != nil {
		t.Fatal(err)
	}
	if e.reports.Count(NotStreaming+" "+existingID+": cannot start its stream: state locked") != 1 {
		t.Fatalf("reports = %q", e.reports.String())
	}
	if e.reports.Count("was not written") != 0 || e.reports.Count("was refused (see above)") != 1 {
		t.Fatalf("the end does not say the file was refused: %q", e.reports.String())
	}
}
