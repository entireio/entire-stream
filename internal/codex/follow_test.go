package codex

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/trigger"
)

// following is a Follow running on a session codex runs, until end.
type following struct {
	cfg     Config
	s       Session
	starter *fakeStarter
	reports *reports
	end     chan struct{}
	done    chan error
}

// followSession runs Follow on s with cfg (its Report replaced).
func followSession(t *testing.T, cfg Config, s Session) *following {
	t.Helper()
	rep := &reports{}
	cfg.Report = rep.report
	f := &following{cfg: cfg, s: s, starter: &fakeStarter{}, reports: rep, end: make(chan struct{}), done: make(chan error, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	go func() { f.done <- Follow(ctx, cfg, s, f.starter, f.end) }()
	t.Cleanup(func() {
		cancel()
		<-f.done //nolint:errcheck // the tests check what they expect
	})
	return f
}

// exit is codex exiting: end closed, Follow's result.
func (f *following) exit(t *testing.T) error {
	t.Helper()
	close(f.end)
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Follow did not return after the end")
		return nil
	}
}

// newSessionAt writes session id's first file, run in cwd with extra
// session_meta fields, its turns rolloutTurns, in today's day folder.
func newSessionAt(t *testing.T, cfg Config, id, cwd, extra string) {
	t.Helper()
	writeRollout(t, cfg, dayFolder(time.Now()), rolloutName(id), strings.Replace(metaLine(cwd, extra), rolloutID, id, 1)+rolloutTurns+turnEnded)
}

// turnEnded ends rolloutTurns' last turn: codex exits with no turn running.
const turnEnded = `{"timestamp":"2030-01-02T03:05:04.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t2"}}` + "\n"

// A new session: the rollouts there before launch, sub-agents', other
// clients' and Codex's internal ones, another folder's (a subfolder of the
// checkout's too), one whose session began before launch and a
// half-written one are passed over; the first new rollout of the launch
// folder from a terminal codex (here as 0.166 saves it: source vscode,
// originator codex-tui) streams, under its ID, and is closed when codex
// exits.
func TestFollowNewSession(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	newSessionAt(t, cfg, fresh(1), cfg.Repo, "") // before launch: not this run's
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the waiting report", func() bool { return f.reports.count("Waiting for the new Codex session's file") == 1 })
	sub := filepath.Join(cfg.Repo, "sub")
	for i, extra := range []string{
		`"source":{"subagent":{"thread_spawn":{"parent_thread_id":"` + threadE + `","depth":1}}}`,
		`"source":"exec"`,
		`"source":"exec","originator":"codex_exec"`,
		`"source":"mcp"`,
		`"source":"appServer","originator":"codex-app-server"`,
		`"source":{"internal":"guardian"}`,
		`"source":{"internal":"memory_consolidation"}`,
		`"source":{"custom":"x"}`,
		`"source":"vscode","originator":"codex_vscode"`,
		`"source":"vscode","originator":"codex_desktop"`,
	} {
		newSessionAt(t, cfg, fresh(10+i), cfg.Repo, extra)
	}
	newSessionAt(t, cfg, fresh(30), t.TempDir(), "")
	newSessionAt(t, cfg, fresh(31), sub, "")
	newSessionAt(t, cfg, threadC, cfg.Repo, "") // its ID's time is long before launch
	// Codex creates the file, then writes session_meta: empty, then half
	// a line, it is looked at again.
	ours := fresh(2)
	half := writeRollout(t, cfg, dayFolder(time.Now()), rolloutName(ours), "")
	time.Sleep(3 * trigger.DefaultDebounce)
	meta := strings.Replace(metaLine(cfg.Repo, liveTUI), rolloutID, ours, 1)
	if err := os.WriteFile(half, []byte(meta[:20]), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * trigger.DefaultDebounce)
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams before the session's file was written: %+v", n, f.starter.starts)
	}
	if err := os.WriteFile(half, []byte(meta+rolloutTurns+turnEnded), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	tr, sess := f.starter.first()
	if tr.SessionID != ours || tr.Agent != AgentName || tr.FormatTag != formatRollout {
		t.Fatalf("transcript = %+v", tr)
	}
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if sess.log() != callsEnded || f.starter.count() != 1 {
		t.Fatalf("session calls = %q, %d streams; want %q and 1", sess.log(), f.starter.count(), callsEnded)
	}
	if f.reports.count(NotStreaming) != 0 || f.reports.count("Codex session "+ours+" ended") != 1 || f.reports.count("began before this codex started") != 1 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// Codex creates the rollout with session_meta before it saves the first
// prompt, then appends every step while keeping the file open. On Windows
// such writes notify nothing until the file is closed: the stream must
// still start and follow each step with the file open all along.
func TestFollowNewSessionPromptAppendedToOpenRollout(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the waiting report", func() bool {
		return f.reports.count("Waiting for the new Codex session's file") == 1
	})
	id := fresh(40)
	path := writeRollout(t, cfg, dayFolder(time.Now()), rolloutName(id), "")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() }) // before the folder's removal: Windows removes no open file
	meta := strings.Replace(metaLine(cfg.Repo, liveTUI), rolloutID, id, 1)
	if _, err := file.WriteString(meta); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the new rollout to be found", func() bool {
		return f.reports.count("Found the new Codex session "+id) == 1
	})
	waitFor(t, "the first prompt wait", func() bool {
		return f.reports.count("Codex session "+id+": waiting for the session's first prompt to be saved") == 1
	})
	if _, err := file.WriteString(rolloutTurns); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the stream to start with the file still open", func() bool {
		return f.starter.count() == 1
	})
	tr, sess := f.starter.first()
	if tr.SessionID != id {
		t.Fatalf("streamed %s, want %s", tr.SessionID, id)
	}
	changes := sess.changes()
	if _, err := file.WriteString(turnEnded); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the next step to reach the stream with the file still open", func() bool {
		return sess.changes() > changes
	})
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
}

// Launched in a linked folder, the session is found by the cwd Codex
// saves, links resolved.
func TestFollowNewSessionInALinkedFolder(t *testing.T) {
	t.Parallel()
	cfg := symlinkedCheckout(t, rolloutConfig(t))
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	id := fresh(1)
	newSessionAt(t, cfg, id, resolve(cfg.Repo), "")
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	if tr, _ := f.starter.first(); tr.SessionID != id {
		t.Fatalf("streamed %s", tr.SessionID)
	}
}

// Two new rollouts of the launch folder seen together (another codex runs
// there): neither is streamed, and the reports say so.
func TestFollowNewSessionRefusesTwo(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	a, b := fresh(1), fresh(2)
	newSessionAt(t, cfg, a, cfg.Repo, "")
	newSessionAt(t, cfg, b, cfg.Repo, "")
	f := followSession(t, cfg, s)
	waitFor(t, "the refusal", func() bool { return f.reports.count(NotStreaming+": "+a+" and "+b) == 1 })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams", n)
	}
	if f.reports.count("couldn't be told apart") != 1 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// Another codex running in the launch folder (Config.OtherCodex): the new
// session can't be told from its sessions, so nothing streams and the
// reports say why. A check that can't run is reported, and the session is
// told apart by its start time.
func TestFollowNewSessionBesideAnotherCodex(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	var asked []string
	cfg.OtherCodex = func(dir string) ([]int, error) { asked = append(asked, dir); return []int{4242}, nil }
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	id := fresh(1)
	newSessionAt(t, cfg, id, cfg.Repo, "")
	waitFor(t, "the refusal", func() bool { return f.reports.count(NotStreaming+": "+id+" appeared in") == 1 })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if f.starter.count() != 0 || f.reports.count("process 4242") != 1 || len(asked) == 0 || asked[0] != cfg.Repo {
		t.Fatalf("%d streams, asked %v, reports %q", f.starter.count(), asked, f.reports.all())
	}

	cfg = rolloutConfig(t)
	cfg.OtherCodex = func(string) ([]int, error) { return nil, errors.New("no lsof") }
	if s, err = Expect(cfg, cfg.Repo); err != nil {
		t.Fatal(err)
	}
	g := followSession(t, cfg, s)
	newSessionAt(t, cfg, threadC, cfg.Repo, "") // began long before: not ours
	newSessionAt(t, cfg, id, cfg.Repo, "")
	waitFor(t, "the stream to start", func() bool { return g.starter.count() == 1 })
	if tr, _ := g.starter.first(); tr.SessionID != id || g.reports.count("Can't check for another codex") != 1 {
		t.Fatalf("streamed %s, reports %q", tr.SessionID, g.reports.all())
	}
}

// A new session of the folder after the run's (codex's /new) is reported,
// not streamed.
func TestFollowReportsALaterSession(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	newSessionAt(t, cfg, fresh(1), cfg.Repo, "")
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	later, other := fresh(2), fresh(3)
	newSessionAt(t, cfg, later, cfg.Repo, "")
	newSessionAt(t, cfg, other, t.TempDir(), "") // another folder's: not reported
	waitFor(t, "the later session reported", func() bool { return f.reports.count(NotStreaming+" "+later) == 1 })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if f.starter.count() != 1 || f.reports.count(other) != 0 {
		t.Fatalf("%d streams, reports %q", f.starter.count(), f.reports.all())
	}
}

// codex exiting before any prompt: no rollout, nothing streamed, said so.
func TestFollowNewSessionNeverSaved(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if f.starter.count() != 0 || f.reports.count("Codex saved no new session") != 1 {
		t.Fatalf("%d streams, reports %q", f.starter.count(), f.reports.all())
	}
}

// The day folders looked in run from the launch day's to today's: a
// session launched before midnight is found in the next day's folder,
// and its launch day's new files are looked at too.
func TestFollowNewSessionAcrossMidnight(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	s, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	s.launched = time.Now().AddDate(0, 0, -2)
	f := &rolloutFollower{s: s}
	if days := f.days(); len(days) != 3 || days[0] != dayFolder(s.launched) || days[2] != dayFolder(time.Now()) {
		t.Fatalf("days = %v", days)
	}
	s.launched = time.Now().AddDate(0, 0, -1)
	id := fresh(1)
	yesterday := writeRollout(t, cfg, dayFolder(s.launched), rolloutName(id), strings.Replace(metaLine(cfg.Repo, ""), rolloutID, id, 1)+rolloutTurns)
	g := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return g.starter.count() == 1 })
	if g.reports.count(yesterday) != 1 {
		t.Fatalf("reports %q", g.reports.all())
	}
}

// Writes after codex exits push the end back (up to 5 s): a line saved
// more than 750 ms after the exit is still streamed before the session
// ends. The turn starts right after the exit, so the end's 750 ms settle,
// which reads the file again, sees it running however late the runner
// delivers file notifications (Windows' can come after the settle).
func TestFollowEndWaitsForLateWrites(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns+turnEnded)
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	appendTo := func(line string) {
		file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Error(err)
			return
		}
		_, err = file.WriteString(line)
		if err := errors.Join(err, file.Close()); err != nil {
			t.Error(err)
		}
	}
	late := `{"timestamp":"t","type":"event_msg","payload":{"type":"task_complete","turn_id":"t8"}}` + "\n"
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		<-f.end // codex exited
		appendTo(`{"timestamp":"t","type":"event_msg","payload":{"type":"task_started","turn_id":"t8"}}` + "\n")
		time.Sleep(1100 * time.Millisecond) // 1.1 s after the exit
		appendTo(late)
	}()
	// The writes end before the test does: a t.Error after it would panic,
	// and the folder they write to goes with the test.
	defer func() { <-wrote }()
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	tr, _ := f.starter.first()
	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(data), late) {
		t.Fatalf("the line saved 1.1 s after the exit wasn't streamed before the end:\n%s", data[max(0, len(data)-300):])
	}
}

// A second run that finds the session another run streams (its Claim
// fails) leaves that run's log alone: the first run's stream reads each
// line once.
func TestFollowSecondRunLeavesTheLogAlone(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	s1, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	f1 := followSession(t, cfg, s1)
	id := fresh(1)
	newSessionAt(t, cfg, id, cfg.Repo, "")
	waitFor(t, "the first run's stream", func() bool { return f1.starter.count() == 1 })
	time.Sleep(3 * trigger.DefaultDebounce) // it copied everything
	path := filepath.Join(cfg.CodexHome, rolloutsFolder, filepath.FromSlash(dayFolder(time.Now())), rolloutName(id))
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(`{"timestamp":"t","type":"event_msg","payload":{"type":"task_started","turn_id":"t9"}}` + "\n")
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	cfg2 := cfg
	cfg2.Claim = func(string) error { return errors.New("session locked") }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second) // a second run that streams never returns by itself
	defer cancel()
	err = Follow(ctx, cfg2, s2, &fakeStarter{}, make(chan struct{}))
	if err == nil || !strings.Contains(err.Error(), "session locked") {
		t.Fatalf("the second run: %v, want the lock refused", err)
	}
	time.Sleep(4 * trigger.DefaultDebounce)
	tr, _ := f1.starter.first()
	lf, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(lf)
	if err := errors.Join(err, lf.Close()); err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(src) {
		t.Fatalf("the first run's log differs from the rollout (%d vs %d bytes)", len(data), len(src))
	}
}

// A resumed session streams from its first file and is closed when codex
// exits. One still undecided then (a Codex that saves no task_started)
// takes the old path: refused.
func TestFollowResumedSession(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns+turnEnded)
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if _, sess := f.starter.first(); sess.log() != callsEnded {
		t.Fatalf("session calls = %q", sess.log())
	}

	old := `{"timestamp":"t","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}}` + "\n"
	writeRollout(t, cfg, "2030/01/02", rolloutName(threadB), strings.Replace(metaLine(cfg.Repo, ""), rolloutID, threadB, 1)+old)
	s, err = Resume(cfg, threadB)
	if err != nil {
		t.Fatal(err)
	}
	f = followSession(t, cfg, s)
	waitFor(t, "the waiting report", func() bool { return f.reports.count(reportWaiting) == 1 })
	if err := f.exit(t); !errors.Is(err, errOldFormat) {
		t.Fatalf("Follow = %v, want the old format refused", err)
	}
	if f.starter.count() != 0 {
		t.Fatal("an old-format session was streamed")
	}
}

// Follow needs a session from Expect or Resume.
func TestFollowNeedsASession(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	if err := Follow(t.Context(), cfg, Session{ID: threadA, Dir: cfg.Repo}, &fakeStarter{}, nil); err == nil {
		t.Fatal("Follow of a made-up session succeeded")
	}
}

// Another new rollout whose session_meta can't be read for now stays to be
// judged again, and is reported once it can be read.
func TestFollowPendingRetriesAReadError(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	cfg := rolloutConfig(t)
	rep := &reports{}
	cfg.Report = rep.report
	day := dayFolder(time.Now())
	later := fresh(2)
	path := writeRollout(t, cfg, day, rolloutName(later), strings.Replace(metaLine(cfg.Repo, ""), rolloutID, later, 1))
	f := &rolloutFollower{cfg: cfg, s: Session{Dir: cfg.Repo, launched: time.Now()}, r: Rollout{ID: fresh(1)}, pending: map[string]int{path: 0}, judged: map[string]bool{}}
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	f.checkPending()
	if f.pending[path] != 1 || len(rep.all()) != 0 {
		t.Fatalf("after a read error: pending %v, reports %q", f.pending, rep.all())
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	f.checkPending()
	if len(f.pending) != 0 || rep.count(NotStreaming+" "+later) != 1 {
		t.Fatalf("once readable: pending %v, reports %q", f.pending, rep.all())
	}
}
