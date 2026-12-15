package codex

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func turnLine(kind, turn string) string {
	return `{"timestamp":"2030-01-02T03:04:05.000Z","type":"event_msg","payload":{"type":"` + kind + `","turn_id":"` + turn + `"}}` + "\n"
}

// lineScan follows task_started, task_complete and turn_aborted as the
// file grows: a long task_complete counts, a line of another type quoting
// one doesn't, a partial line waits for its newline, and a new file (a
// continuation) or a rewritten one is read from its start.
func TestTurnState(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	open := func(cf chainFile) (*os.File, error) { return os.Open(filepath.Join(dir, cf.name)) }
	appendTo := func(name, s string) {
		t.Helper()
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.WriteString(s)
		if err := errors.Join(err, f.Close()); err != nil {
			t.Fatal(err)
		}
	}
	var ts fileScans
	var files []chainFile
	check := func(what, name string, want bool) {
		t.Helper()
		if !slices.ContainsFunc(files, func(cf chainFile) bool { return cf.name == name }) {
			files = append(files, chainFile{day: "2030/01/02", name: name})
		}
		got, _, err := ts.update(files, open)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("%s: running = %v, want %v", what, got, want)
		}
	}
	first := "rollout-a.jsonl"
	appendTo(first, metaLine("", ""))
	check("no turn yet", first, false)
	appendTo(first, turnLine("task_started", "t1"))
	check("a turn started", first, true)
	quoted := `{"timestamp":"t","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"{\"timestamp\":\"t\",\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\"}}"}]}}` + "\n"
	appendTo(first, quoted)
	check("a message quoting task_complete", first, true)
	long := `{"timestamp":"t","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1","last_agent_message":"` + strings.Repeat("x", 200_000) + `"}}` + "\n"
	appendTo(first, long[:100])
	check("half a task_complete", first, true)
	appendTo(first, long[100:])
	check("a long task_complete", first, false)
	appendTo(first, turnLine("task_started", "t2"))
	check("a second turn", first, true)
	appendTo(first, turnLine("turn_aborted", "t2"))
	check("an interrupted turn", first, false)
	// As Codex 0.167 saves them: an ordinal first, the payload's type
	// after another field.
	appendTo(first, `{"timestamp":"t","ordinal":7,"type":"event_msg","payload":{"type":"task_started","turn_attribution":{"turn_id":"t4"}}}`+"\n")
	check("a turn with an ordinal", first, true)
	appendTo(first, `{"payload":{"turn_id":"t4","type":"task_complete"},"ordinal":8,"timestamp":"t","type":"event_msg"}`+"\n")
	check("fields in another order", first, false)

	long = `{"payload":{"type":"task_started","note":"` + strings.Repeat("y", 5000) + `"},"type":"event_msg"}` + "\n"
	appendTo(first, long)
	check("its type after a long payload", first, true)
	appendTo(first, turnLine("task_complete", "t5"))
	check("ended again", first, false)

	second := "rollout-a_2.jsonl"
	appendTo(second, metaLine("", "")+turnLine("task_started", "t3"))
	check("a continuation's turn", second, true)
	if err := os.WriteFile(filepath.Join(dir, second), []byte(metaLine("", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	check("the file rewritten shorter", second, false)
	// A turn still running in the first file runs on when a continuation
	// with an ended turn appears.
	appendTo(first, turnLine("task_started", "t6"))
	appendTo(second, turnLine("task_started", "t7")+turnLine("task_complete", "t7"))
	check("a turn in the first file, one ended in the second", second, true)
}

// The notices a follow gives the terminal.
type notices struct {
	mu    sync.Mutex
	lines []string
}

func (n *notices) notice(s string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lines = append(n.lines, s)
}

func (n *notices) all() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.lines)
}

func (n *notices) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.lines)
}

// Codex 0.167 goes on with a running turn in the background once its TUI
// exits: the follow says so on the terminal, streams the rest of the turn
// and ends the session only once the turn ends.
func TestFollowDrainsATurnRunningAtExit(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	var n notices
	cfg.Notice = n.notice
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns) // t2 runs
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	close(f.end)
	waitFor(t, "the notice", func() bool { return n.count() == 1 })
	time.Sleep(2 * time.Second) // well past the settle: the turn still runs
	select {
	case err := <-f.done:
		t.Fatalf("Follow returned (%v) while the turn ran", err)
	default:
	}
	rest := `{"timestamp":"2030-01-02T03:05:10.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t2","item":{"type":"AgentMessage","id":"m4","content":[{"type":"Text","text":"Finished in the background."}]}}}` + "\n" +
		turnLine("task_complete", "t2")
	_, sess := f.starter.first()
	before := sess.changes()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(rest)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Follow did not return once the turn ended")
	}
	if sess.log() != callsEnded {
		t.Fatalf("session calls = %q, want %q", sess.log(), callsEnded)
	}
	if sess.changes() <= before {
		t.Fatal("the turn's end wasn't streamed before the session ended (no Changed after it was written)")
	}
	if f.reports.count("still running") != 1 || n.count() != 1 {
		t.Fatalf("reports %q, %d notices", f.reports.all(), n.count())
	}
}

// A turn running at exit that then writes nothing for Config.TurnIdle is
// left: the stream stops, open, and the terminal hears so. A quiet turn may
// be a long command, not a dead one, so the session is never closed
// mid-turn.
func TestFollowStopsADrainThatGoesQuiet(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	var n notices
	cfg.Notice = n.notice
	cfg.TurnIdle = 1500 * time.Millisecond
	writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns) // t2 runs
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if _, sess := f.starter.first(); sess.log() != callsStopped {
		t.Fatalf("session calls = %q, want %q (stopped, left open)", sess.log(), callsStopped)
	}
	if f.reports.count("wrote nothing for 1.5s") != 1 || n.count() != 2 {
		t.Fatalf("reports %q, %d notices", f.reports.all(), n.count())
	}
}

// appendLine appends line to the file at path.
func appendLine(t *testing.T, path, line string) {
	t.Helper()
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

// Other sessions' writes during the drain (another codex at work, in any
// folder) keep nothing alive: only the session's own files count.
func TestFollowDrainIgnoresOtherSessions(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.TurnIdle = 1500 * time.Millisecond
	day := dayFolder(time.Now())
	writeRollout(t, cfg, day, rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns) // t2 runs
	other := writeRollout(t, cfg, day, rolloutName(threadB), strings.Replace(metaLine(t.TempDir(), ""), rolloutID, threadB, 1))
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				appendLine(t, other, turnLine("task_started", fmt.Sprint("o", i)))
			}
		}
	}()
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if _, sess := f.starter.first(); sess.log() != callsStopped {
		t.Fatalf("session calls = %q, want %q (stopped, left open)", sess.log(), callsStopped)
	}
}

// A file that can't be read for a while during the drain doesn't end the
// session: the turn runs on, and ends the session once it ends.
func TestFollowDrainOutlastsAnUnreadableFile(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns) // t2 runs
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	close(f.end)
	waitFor(t, "the drain", func() bool { return f.reports.count("still running") == 1 })
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if _, sess := f.starter.first(); sess.log() != "" {
		t.Fatalf("session calls = %q while its file couldn't be read, want none", sess.log())
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	appendLine(t, path, turnLine("task_complete", "t2"))
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Follow did not return once the turn ended")
	}
	if _, sess := f.starter.first(); sess.log() != callsEnded {
		t.Fatalf("session calls = %q, want %q", sess.log(), callsEnded)
	}
}

// quitDuring follows a session whose rollout is turns, closes end and, once
// ready says so, Config.Quit, and returns what Follow returned; n gets the
// terminal's notices.
func quitDuring(t *testing.T, turns string, n *notices, ready func(*following) bool) (*following, error) {
	t.Helper()
	cfg := rolloutConfig(t)
	cfg.Notice = n.notice
	quit := make(chan struct{})
	cfg.Quit = quit
	writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+turns)
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	close(f.end)
	waitFor(t, "the moment to quit", func() bool { return ready(f) })
	close(quit)
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		return f, err
	case <-time.After(5 * time.Second):
		t.Fatal("Follow did not return after Quit")
		return f, nil
	}
}

// A Ctrl-C (Config.Quit) while Codex still runs a turn in the background
// is the user ending the session: it is closed at once, without the rest of
// the turn, and the terminal hears so (a resume streams the rest), whether
// the drain had begun or the end hadn't settled yet.
func TestFollowClosesOnQuitWhileATurnRuns(t *testing.T) {
	t.Parallel()
	for name, ready := range map[string]func(*following) bool{
		"during the drain":  func(f *following) bool { return f.reports.count("still running") == 1 },
		"before the settle": func(*following) bool { return true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var n notices
			f, err := quitDuring(t, rolloutTurns, &n, ready) // t2 runs
			if err != nil {
				t.Fatal(err)
			}
			if _, sess := f.starter.first(); sess.log() != callsEnded {
				t.Fatalf("session calls = %q, want %q (closed)", sess.log(), callsEnded)
			}
			if f.reports.count("closing the session without the rest of the turn, which Codex still runs") != 1 || !slices.ContainsFunc(n.all(), func(s string) bool {
				return strings.Contains(s, "closing the session without the rest of the turn, which Codex still runs")
			}) {
				t.Fatalf("reports %q, notices %q; want the terminal told", f.reports.all(), n.all())
			}
		})
	}
}

// With no turn running, Quit closes the session at once: it has ended.
func TestFollowClosesOnQuitWithNoTurnRunning(t *testing.T) {
	t.Parallel()
	var n notices
	f, err := quitDuring(t, rolloutTurns+turnLine("task_complete", "t2"), &n, func(*following) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if _, sess := f.starter.first(); sess.log() != callsEnded {
		t.Fatalf("session calls = %q, want %q (closed)", sess.log(), callsEnded)
	}
}

// A follow of the session started after codex exited (its end already
// closed) streams what a turn Codex runs on in the background still writes,
// and ends the session only once the turn ends.
func TestFollowAfterExitStreamsTheRestOfTheTurn(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns) // t2 runs
	s, err := Resume(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	f := followSession(t, cfg, s)
	close(f.end) // codex exited already
	waitFor(t, "the drain", func() bool { return f.reports.count("still running") == 1 })
	time.Sleep(1500 * time.Millisecond) // past the settle: the turn still runs
	select {
	case err := <-f.done:
		t.Fatalf("Follow returned (%v) while the turn ran", err)
	default:
	}
	_, sess := f.starter.first()
	before := sess.changes()
	appendLine(t, path, `{"timestamp":"2030-01-02T03:05:10.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t2","item":{"type":"AgentMessage","id":"m4","content":[{"type":"Text","text":"Done later."}]}}}`+"\n"+turnLine("task_complete", "t2"))
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Follow did not return once the turn ended")
	}
	if sess.log() != callsEnded || sess.changes() <= before {
		t.Fatalf("session calls = %q, changes %d (were %d); want the rest streamed, then %q", sess.log(), sess.changes(), before, callsEnded)
	}
}
