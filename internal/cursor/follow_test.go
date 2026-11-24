package cursor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// fakeSession records what the agent package asks of one started session.
type fakeSession struct {
	mu           sync.Mutex
	changed      int
	changedAtEnd int      // changed when Ended was called
	calls        []string // "ended", "flush", "stop", in order
}

func (s *fakeSession) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *fakeSession) Stop()    { s.record("stop") }

func (s *fakeSession) Ended() {
	s.mu.Lock()
	s.changedAtEnd = s.changed
	s.mu.Unlock()
	s.record("ended")
}

func (s *fakeSession) Flush(ctx context.Context) error {
	s.record("flush")
	return ctx.Err()
}

func (s *fakeSession) record(call string) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
}

func (s *fakeSession) changes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

func (s *fakeSession) log() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, ",")
}

// fakeStarter records every Start.
type fakeStarter struct {
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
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

func (f *fakeStarter) first() (sessionsource.Transcript, *fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[0], f.sessions[0]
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

func (r *reports) has(s string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, l := range r.lines {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

// following is a running Follow.
type following struct {
	t       *testing.T
	starter *fakeStarter
	reports *reports
	end     chan struct{}
	done    chan error
}

// follow runs Follow on s with cfg until the test ends.
func follow(t *testing.T, cfg Config, s Session) *following {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &following{t: t, starter: &fakeStarter{}, reports: &reports{}, end: make(chan struct{}), done: make(chan error, 1)}
	cfg.Report = f.reports.add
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

// appendLine appends userLine to the file at path.
func appendLine(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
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

// A new session's folders don't exist yet (Cursor writes the transcript at
// the first step after the first prompt): Follow waits for them, starts the
// stream once the transcript exists, reports its writes, and on end ends,
// flushes and stops it.
func TestFollowANewSession(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	s, err := Expect(e.cfg, e.repo, id1)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1, false, false)) // made at launch
	time.Sleep(50 * time.Millisecond)
	if f.starter.count() != 0 {
		t.Fatal("started before the transcript exists")
	}
	path := e.transcript(t, e.repo, id1, userLine)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	tr, sess := f.starter.first()
	if tr.SessionID != id1 || tr.Agent != AgentName || tr.CWD != e.repo || !tr.RewritesInPlace {
		t.Fatalf("started %+v", tr)
	}
	r, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	before := sess.changes()
	appendLine(t, path)
	waitFor(t, "Changed after a write", func() bool { return sess.changes() > before })
	close(f.end)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	if got := sess.log(); got != "ended,flush,stop" {
		t.Errorf("calls %q, want ended,flush,stop", got)
	}
}

// A write Cursor makes shortly after it exits (it writes the transcript
// asynchronously) is still read before the session is ended.
func TestFollowReadsAWriteAfterExit(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1, true, false))
	path := e.transcript(t, e.repo, id1, userLine)
	s, err := Locate(e.cfg, id1)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	_, sess := f.starter.first()
	before := sess.changes()
	close(f.end)
	// The end itself reads the transcript once; the write comes after that.
	waitFor(t, "Changed at the end", func() bool { return sess.changes() > before })
	written := sess.changes()
	appendLine(t, path)
	if err := f.returned(); err != nil {
		t.Fatal(err)
	}
	sess.mu.Lock()
	atEnd := sess.changedAtEnd
	sess.mu.Unlock()
	if atEnd <= written {
		t.Errorf("ended without reading the write made after exit (Changed %d before it, %d at the end)", written, atEnd)
	}
	if got := sess.log(); got != "ended,flush,stop" {
		t.Errorf("calls %q, want ended,flush,stop", got)
	}
}

// Expect in a folder reached through a symbolic link expects the transcript
// in the projects folder named after the physical folder, as Cursor's
// process.cwd() is.
func TestExpectFromALinkedFolder(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	link := filepath.Join(filepath.Dir(e.repo), "link")
	if err := os.Symlink(e.repo, link); err != nil {
		t.Fatal(err)
	}
	cfg := e.cfg
	cfg.Repo = link
	s, err := Expect(cfg, link, id1)
	if err != nil {
		t.Fatal(err)
	}
	if want := transcriptPath(cfg, folderName(e.repo), id1); s.File != want {
		t.Fatalf("expects %s, want %s", s.File, want)
	}
	f := follow(t, cfg, s)
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1, false, false))
	e.transcript(t, e.repo, id1, userLine)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
}

// Follow streams only the session it was given: another new session folder
// (another cursor-agent in the same folder, an older chat resumed there, the
// IDE's agent, or Cursor naming its session itself) is never taken, whether
// or not Cursor made the chat of the ID yet.
func TestFollowNeverTakesAnotherSession(t *testing.T) {
	t.Parallel()
	t.Run("the ID's chat exists", func(t *testing.T) {
		t.Parallel()
		e := newTestEnv(t)
		s, err := Expect(e.cfg, e.repo, id1)
		if err != nil {
			t.Fatal(err)
		}
		f := follow(t, e.cfg, s)
		e.chat(t, e.repo, id1, metaJSON(e.repo, 1, false, false))
		e.chat(t, e.repo, id2, metaJSON(e.repo, 1, true, false))
		e.transcript(t, e.repo, id2, userLine)
		time.Sleep(400 * time.Millisecond)
		if f.starter.count() != 0 {
			t.Fatal("took the other session")
		}
		e.transcript(t, e.repo, id1, userLine)
		waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
		if tr, _ := f.starter.first(); tr.SessionID != id1 {
			t.Fatalf("started %s, want %s", tr.SessionID, id1)
		}
	})
	t.Run("a new folder without a chat (the IDE's)", func(t *testing.T) {
		t.Parallel()
		e := newTestEnv(t)
		s, err := Expect(e.cfg, e.repo, id1)
		if err != nil {
			t.Fatal(err)
		}
		f := follow(t, e.cfg, s)
		e.transcript(t, e.repo, id2, userLine) // the Cursor IDE's agent: no chat
		time.Sleep(400 * time.Millisecond)
		if f.starter.count() != 0 {
			t.Fatal("took the IDE's session")
		}
		e.chat(t, e.repo, id1, metaJSON(e.repo, 1, false, false))
		e.transcript(t, e.repo, id1, userLine)
		waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
		if tr, _ := f.starter.first(); tr.SessionID != id1 {
			t.Fatalf("started %s, want %s", tr.SessionID, id1)
		}
	})
	t.Run("a concurrent cursor-agent's session", func(t *testing.T) {
		t.Parallel()
		e := newTestEnv(t)
		s, err := Expect(e.cfg, e.repo, id1)
		if err != nil {
			t.Fatal(err)
		}
		f := follow(t, e.cfg, s)
		e.chat(t, e.repo, id2, metaJSON(e.repo, 1, true, false)) // the other's
		e.transcript(t, e.repo, id2, userLine)                   // its first step, before ours made its chat
		time.Sleep(400 * time.Millisecond)
		e.chat(t, e.repo, id1, metaJSON(e.repo, 1, false, false))
		time.Sleep(400 * time.Millisecond)
		if f.starter.count() != 0 {
			tr, _ := f.starter.first()
			t.Fatalf("took %s, another cursor-agent's session", tr.SessionID)
		}
	})
	t.Run("an old chat resumed elsewhere", func(t *testing.T) {
		t.Parallel()
		e := newTestEnv(t)
		e.chat(t, e.repo, id2, metaJSON(e.repo, 1, false, false)) // never prompted: no transcript
		s, err := Expect(e.cfg, e.repo, id1)
		if err != nil {
			t.Fatal(err)
		}
		f := follow(t, e.cfg, s)
		e.transcript(t, e.repo, id2, userLine) // resumed by a plain cursor-agent
		time.Sleep(400 * time.Millisecond)
		if f.starter.count() != 0 {
			tr, _ := f.starter.first()
			t.Fatalf("took %s, an old chat resumed by another cursor-agent", tr.SessionID)
		}
	})
	t.Run("Cursor named its session itself", func(t *testing.T) {
		t.Parallel()
		e := newTestEnv(t)
		e.transcript(t, e.repo, id3, userLine) // an earlier session of the folder
		s, err := Expect(e.cfg, e.repo, id1)
		if err != nil {
			t.Fatal(err)
		}
		f := follow(t, e.cfg, s)
		e.chat(t, e.repo, id2, metaJSON(e.repo, 1, true, false))
		appendLine(t, e.transcript(t, e.repo, id3, userLine)) // written again: not new
		e.transcript(t, e.repo, id2, userLine)
		time.Sleep(400 * time.Millisecond)
		close(f.end)
		if err := f.returned(); err != nil {
			t.Fatal(err)
		}
		if f.starter.count() != 0 {
			t.Fatal("started a session")
		}
		// cursor-agent exited without writing ours: the other is named, not
		// streamed.
		if !f.reports.has("Cursor session "+id1+" wrote no transcript") || !f.reports.has("were not streamed") ||
			!f.reports.has(id2) || f.reports.has(id3) {
			t.Errorf("reports %q", f.reports.lines)
		}
	})
}

// A located session's transcript that exists starts at once; a symbolic
// link in its place is refused.
func TestFollowALocatedSession(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1, true, false))
	e.transcript(t, e.repo, id1, userLine)
	s, err := Locate(e.cfg, id1)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, e.cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })

	e.chat(t, e.repo, id2, metaJSON(e.repo, 1, true, false))
	link := e.transcript(t, e.repo, id2, "")
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "elsewhere.jsonl")
	if err := os.WriteFile(target, []byte(userLine), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	s, err = Locate(e.cfg, id2)
	if err != nil {
		t.Fatal(err)
	}
	g := follow(t, e.cfg, s)
	waitFor(t, "the refusal", func() bool { return g.reports.has(NotStreaming + " " + id2) })
	close(g.end)
	if err := g.returned(); err != nil {
		t.Fatal(err)
	}
	if g.starter.count() != 0 || !g.reports.has("was refused") {
		t.Errorf("started %d, reports %q", g.starter.count(), g.reports.lines)
	}
}

// An ID given in upper case is the session's own, lower-case one (Cursor
// makes lower-case IDs; a case-insensitive file system opens either, but
// names the files in lower case): the stream has the canonical ID and sees
// the transcript's writes.
func TestFollowAnUpperCaseID(t *testing.T) {
	t.Parallel()
	const id = "abcdefab-1111-4111-8111-111111111111"
	e := newTestEnv(t)
	e.chat(t, e.repo, id, metaJSON(e.repo, 1, true, false))
	path := e.transcript(t, e.repo, id, userLine)
	s, err := Locate(e.cfg, strings.ToUpper(id))
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != id || s.File != path {
		t.Fatalf("Locate = %+v, want %s at %s", s, id, path)
	}
	f := follow(t, e.cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	tr, sess := f.starter.first()
	if tr.SessionID != id {
		t.Fatalf("streams %s, want %s", tr.SessionID, id)
	}
	before := sess.changes()
	appendLine(t, path)
	waitFor(t, "Changed after a write", func() bool { return sess.changes() > before })

	if s, err := Expect(e.cfg, e.repo, strings.ToUpper(id2)); err != nil || s.ID != id2 || s.File != transcriptPath(e.cfg, folderName(e.repo), id2) {
		t.Errorf("Expect = %+v, %v; want %s", s, err, id2)
	}
}

// Cancelling Follow stops the stream without ending it: it stays open for
// a resume.
func TestFollowStopsWithoutEndingOnCancel(t *testing.T) {
	t.Parallel()
	e := newTestEnv(t)
	e.chat(t, e.repo, id1, metaJSON(e.repo, 1, true, false))
	e.transcript(t, e.repo, id1, userLine)
	s, err := Locate(e.cfg, id1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	starter := &fakeStarter{}
	done := make(chan error, 1)
	go func() { done <- Follow(ctx, e.cfg, s, starter, nil) }()
	waitFor(t, "the stream to start", func() bool { return starter.count() == 1 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, sess := starter.first(); sess.log() != "stop" {
		t.Errorf("calls %q, want stop only", sess.log())
	}
}
