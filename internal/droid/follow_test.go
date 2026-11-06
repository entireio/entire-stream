package droid

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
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
	s.mu.Unlock()
	return nil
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
	fail     error // when set, every Start fails with it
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
	s := &fakeSession{}
	f.starts = append(f.starts, t)
	f.sessions = append(f.sessions, s)
	return s, nil
}

func (f *fakeStarter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.starts)
}

// first returns the first transcript started and its session.
func (f *fakeStarter) first() (sessionsource.Transcript, *fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[0], f.sessions[0]
}

// waitFor polls cond until it holds or a deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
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

func (r *reports) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.lines, "\n")
}

// followEnv is a temporary Factory home and checkout, with a Config
// reporting into reports.
type followEnv struct {
	repo, home string
	cfg        Config
	reports    *reports
}

func newFollowEnv(t *testing.T) *followEnv {
	t.Helper()
	e := &followEnv{repo: realDir(t), home: t.TempDir(), reports: &reports{}}
	e.cfg = Config{Repo: e.repo, Home: e.home, Report: e.reports.add}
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

// started waits for the first Start and returns it.
func (f *following) started() (sessionsource.Transcript, *fakeSession) {
	f.t.Helper()
	waitFor(f.t, "a stream to start", func() bool { return f.starter.count() > 0 })
	return f.starter.first()
}

// A new session's folder doesn't exist yet: Follow waits for it, skips a
// Worker's file, another folder's session and a file still without its
// header, and streams the first new file that is the session. On end it
// ends, flushes and stops it.
func TestFollowFindsTheNewSession(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	waitFor(t, "the waiting report", func() bool { return e.reports.count("Waiting for the new Droid session's file") == 1 })
	if _, err := os.Stat(filepath.Join(e.home, factoryFolder)); !os.IsNotExist(err) {
		t.Fatalf("Follow created .factory: %v", err)
	}
	writeSession(t, e.home, folderName(e.repo), e.repo, "worker", "parent", time.Now())
	writeSession(t, e.home, folderName(e.repo), filepath.Join(e.repo, "sub"), "sub-session", "", time.Now())
	partial := filepath.Join(s.store.dir, "partial.jsonl")
	if err := os.WriteFile(partial, []byte(`{"type":"session_start","id":"partial"`), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * trigger.DefaultDebounce)
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams before the session's file", n)
	}
	file := writeSession(t, e.home, "", e.repo, "0d1e-new", "", time.Now())
	tr, sess := f.started()
	if tr.SessionID != "0d1e-new" || tr.Agent != AgentName || tr.CWD != e.repo || tr.NewAdapter == nil || tr.NewAdapter() == nil || !tr.RewritesInPlace {
		t.Fatalf("transcript = %+v", tr)
	}
	r, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	waitFor(t, "the initial Changed", func() bool { return sess.changes() > 0 })
	// The partial file completes as another session's: nothing changes.
	if err := os.WriteFile(partial, []byte(headerLine("partial", e.repo, "")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := sess.changes()
	appendLines(t, file, userLine("m2", "more"))
	waitFor(t, "Changed after a write", func() bool { return sess.changes() > base })
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 1 {
		t.Fatalf("started %d streams, want 1", n)
	}
	if calls, deadline := sess.log(); calls != "ended,flush,stop" || !deadline {
		t.Errorf("calls %q (flush deadline %v), want ended, a bounded flush, stop", calls, deadline)
	}
	if e.reports.count("Streaming Droid session 0d1e-new") != 1 || e.reports.count("Droid session 0d1e-new ended") != 1 {
		t.Errorf("reports:\n%s", e.reports)
	}
}

// A session file that was in the folder before launch is not the new
// session, even when Droid writes to it.
func TestFollowSkipsFilesFromBeforeLaunch(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	old := writeSession(t, e.home, "", e.repo, "old", "", time.Now())
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	appendLines(t, old, userLine("m2", "more"))
	time.Sleep(2 * trigger.DefaultDebounce)
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams for the old file", n)
	}
	writeSession(t, e.home, "", e.repo, "new", "", time.Now())
	if tr, _ := f.started(); tr.SessionID != "new" {
		t.Fatalf("started %s, want new; reports:\n%s", tr.SessionID, e.reports)
	}
}

// Two new session files at once are another droid in the folder: neither
// is streamed, and the end says why.
func TestFollowRefusesTwoNewSessions(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	writeSession(t, e.home, "", e.repo, "one", "", time.Now())
	writeSession(t, e.home, "", e.repo, "two", "", time.Now())
	f := follow(t, e.cfg, s)
	want := NotStreaming + ": one.jsonl and two.jsonl appeared together"
	waitFor(t, "the refusal", func() bool { return e.reports.count(want) == 1 })
	writeSession(t, e.home, "", e.repo, "three", "", time.Now())
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if e.reports.count(want) != 1 || e.reports.count("was refused (see above)") != 1 {
		t.Fatalf("reports:\n%s", e.reports)
	}
}

// A folder that grows past maxFolderFiles while Follow waits can't be
// listed whole, so the new session's file may be missing from the listing:
// Follow refuses it rather than waiting with no word.
func TestFollowRefusesAFolderGrownPastTheBound(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s.store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := range maxFolderFiles + 1 {
		if err := os.WriteFile(filepath.Join(s.store.dir, fmt.Sprintf("other-%05d.txt", i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f := follow(t, e.cfg, s)
	writeSession(t, e.home, "", e.repo, "new", "", time.Now())
	want := fmt.Sprintf("%s: %s has more than %d entries", NotStreaming, s.store.dir, maxFolderFiles)
	waitFor(t, "the refusal", func() bool { return e.reports.count(want) == 1 })
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
}

// A located session starts at once. Droid's rewrites of the file (in
// place, or a copy renamed over it) only wake the stream: sessionsource
// replays it, so no second stream starts.
func TestFollowLocatedSessionThroughRewrites(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	file := writeSession(t, e.home, "", e.repo, "0d1e-old", "", time.Now())
	s, err := Locate(e.cfg, "0d1e")
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	tr, sess := f.started()
	if tr.SessionID != "0d1e-old" {
		t.Fatalf("started %s", tr.SessionID)
	}
	waitFor(t, "the initial Changed", func() bool { return sess.changes() > 0 })
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	longer := strings.Replace(string(data), `"title":"t"`, `"title":"a longer title"`, 1)
	base := sess.changes()
	if err := os.WriteFile(file, []byte(longer), 0o600); err != nil { // truncates in place
		t.Fatal(err)
	}
	waitFor(t, "Changed after the rewrite", func() bool { return sess.changes() > base })
	tmp := file + ".tmp"
	if err := os.WriteFile(tmp, []byte(longer+userLine("m2", "more")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base = sess.changes()
	if err := os.Rename(tmp, file); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "Changed after the rename", func() bool { return sess.changes() > base })
	f.cancel()
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 1 {
		t.Fatalf("started %d streams, want 1", n)
	}
	if calls, _ := sess.log(); calls != "stop" {
		t.Fatalf("calls %q, want only stop: the stream stays open", calls)
	}
}

// A new file that can't be read for a moment (here: its mode, as with a
// file vanished or open-file limits) is looked at again on the folder's
// next write, not set aside for good.
func TestFollowRetriesANewFileItCouldNotRead(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == windows {
		t.Skip("a file's mode doesn't make it unreadable on Windows")
	}
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s.store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	file := filepath.Join(s.store.dir, "retried.jsonl")
	if err := os.WriteFile(file, []byte(headerLine("retried", e.repo, "")+"\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the read failure", func() bool { return e.reports.count("Cannot read new Droid session file "+file) == 1 })
	if err := os.Chmod(file, 0o600); err != nil {
		t.Fatal(err)
	}
	appendLines(t, file, userLine("m1", "hi"))
	// kqueue can't watch a file it couldn't open, so the write is seen
	// through the folder: Droid writes <id>.settings.json beside it.
	if err := os.WriteFile(filepath.Join(s.store.dir, "retried.settings.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if tr, _ := f.started(); tr.SessionID != "retried" {
		t.Fatalf("started %s, want retried; reports:\n%s", tr.SessionID, e.reports)
	}
}

// A new file of the folder that ran in another folder (the launch folder
// mis-cased, say) is not the session: it is reported once with why, and
// the end names it rather than saying no file was written.
func TestFollowReportsANewFileOfAnotherFolder(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	other := filepath.Join(filepath.Dir(e.repo), "Other")
	writeSession(t, e.home, folderName(e.repo), other, "elsewhere", "", time.Now())
	why := "it ran in " + other + ", not " + e.repo
	waitFor(t, "the report", func() bool { return e.reports.count(why) == 1 })
	appendLines(t, filepath.Join(s.store.dir, "elsewhere.jsonl"), userLine("m2", "more"))
	time.Sleep(2 * trigger.DefaultDebounce)
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if e.reports.count("was not written") != 0 || e.reports.count("elsewhere.jsonl ("+why+")") != 1 || e.reports.count(why) != 2 {
		t.Fatalf("reports:\n%s", e.reports)
	}
}

// A new file's header cwd is reported quoted when it holds control
// characters, so a file in Droid's folder can't write escapes or forged
// lines to the terminal and the run log.
func TestFollowQuotesAnUnprintableCWD(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	other := filepath.Join(filepath.Dir(e.repo), "Other\x1b[2J\nStreaming Droid session forged")
	cwd, err := json.Marshal(other) // JSON, as Go's %q isn't for \x1b
	if err != nil {
		t.Fatal(err)
	}
	header := strings.Replace(headerLine("elsewhere", "CWD", ""), `"CWD"`, string(cwd), 1)
	dir := filepath.Join(e.home, factoryFolder, sessionsFolder, folderName(e.repo))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "elsewhere.jsonl"), []byte(header+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	why := "it ran in " + strconv.Quote(other) + ", not " + e.repo
	waitFor(t, "the report", func() bool { return e.reports.count(why) == 1 })
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if r := e.reports.String(); strings.ContainsAny(r, "\x1b") || strings.Contains(r, "\nStreaming Droid session forged") {
		t.Fatalf("reports:\n%s", r)
	}
}

// The session's file caught with its header half written is neither set
// aside nor reported: it is read again once the header is complete.
func TestFollowWaitsForAHalfWrittenHeader(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s.store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	file := filepath.Join(s.store.dir, "half.jsonl")
	header := headerLine("half", e.repo, "")
	if err := os.WriteFile(file, []byte(header[:20]), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * trigger.DefaultDebounce)
	if err := os.WriteFile(file, []byte(header+"\n"+userLine("m1", "hi")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if tr, _ := f.started(); tr.SessionID != "half" {
		t.Fatalf("started %s, want half", tr.SessionID)
	}
	if e.reports.count("half.jsonl") != 0 {
		t.Fatalf("reports:\n%s", e.reports)
	}
}

// A write just before droid exits, seen only as end closes, is read
// before the session ends: the end waits for the file to be quiet.
func TestFollowReadsAWriteAtTheEnd(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	file := writeSession(t, e.home, "", e.repo, "s1", "", time.Now())
	s, err := Locate(e.cfg, "s1")
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	_, sess := f.started()
	waitFor(t, "the initial Changed", func() bool { return sess.changes() > 0 })
	time.Sleep(2 * trigger.DefaultDebounce) // nothing pending
	base := sess.changes()
	appendLines(t, file, userLine("m2", "last"))
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if calls, _ := sess.log(); sess.changes() <= base || calls != "ended,flush,stop" {
		t.Fatalf("%d Changed after the last write, then %q; want one before ended,flush,stop", sess.changes()-base, calls)
	}
}

// A located session whose file is rewritten before Follow reads it is
// still refused when its header no longer fits: another session's ID, a
// Worker's, or a cwd outside the checkout.
func TestFollowRefusesALocatedFileThatChanged(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, id, cwd, calling, why string
	}{
		{name: "another ID", id: "s2", why: "its header names session s2, not s1"},
		{name: "a Worker's", id: "s1", calling: "parent", why: "it is a Worker's session"},
		{name: "outside", id: "s1", cwd: "/elsewhere", why: "it ran in /elsewhere, outside"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newFollowEnv(t)
			file := writeSession(t, e.home, "", e.repo, "s1", "", time.Now())
			s, err := Locate(e.cfg, "s1")
			if err != nil {
				t.Fatal(err)
			}
			cwd := cmp.Or(tt.cwd, e.repo)
			if err := os.WriteFile(file, []byte(headerLine(tt.id, cwd, tt.calling)+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			end := make(chan struct{})
			close(end)
			starter := &fakeStarter{}
			if err := Follow(t.Context(), e.cfg, s, starter, end); err != nil {
				t.Fatal(err)
			}
			if starter.count() != 0 || e.reports.count(NotStreaming) != 1 || e.reports.count(tt.why) != 1 {
				t.Fatalf("started %d streams; reports:\n%s", starter.count(), e.reports)
			}
		})
	}
}

func TestFollowReportsNoFile(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	s, err := Expect(e.cfg, e.repo)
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
	if e.reports.count("The new Droid session's file was not written; nothing was streamed.") != 1 {
		t.Fatalf("reports:\n%s", e.reports)
	}
}

func TestFollowReportsAStartFailure(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	writeSession(t, e.home, "", e.repo, "s1", "", time.Now())
	s, err := Locate(e.cfg, "s1")
	if err != nil {
		t.Fatal(err)
	}
	end := make(chan struct{})
	close(end)
	if err := Follow(t.Context(), e.cfg, s, &fakeStarter{fail: errors.New("state locked")}, end); err != nil {
		t.Fatal(err)
	}
	if e.reports.count(NotStreaming+" s1: cannot start its stream: state locked") != 1 || e.reports.count("was refused (see above)") != 1 {
		t.Fatalf("reports:\n%s", e.reports)
	}
}

func TestFollowRefusesAZeroSession(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	if err := Follow(t.Context(), e.cfg, Session{}, &fakeStarter{}, nil); err == nil {
		t.Fatal("Follow(Session{}) streamed nothing without an error")
	}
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
