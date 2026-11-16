package codex

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func turnLine(kind, turn string) string {
	return `{"timestamp":"2030-01-02T03:04:05.000Z","type":"event_msg","payload":{"type":"` + kind + `","turn_id":"` + turn + `"}}` + "\n"
}

// turnState follows task_started, task_complete and turn_aborted as the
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
	var ts turnState
	check := func(what, name string, want bool) {
		t.Helper()
		got, err := ts.update(chainFile{day: "2030/01/02", name: name}, open)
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

	second := "rollout-a_2.jsonl"
	appendTo(second, metaLine("", "")+turnLine("task_started", "t3"))
	check("a continuation's turn", second, true)
	if err := os.WriteFile(filepath.Join(dir, second), []byte(metaLine("", "")), 0o600); err != nil {
		t.Fatal(err)
	}
	check("the file rewritten shorter", second, false)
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

func (n *notices) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.lines)
}

// streamedText is what the follow's stream read: its transcript's file.
func streamedText(t *testing.T, f *following) string {
	t.Helper()
	tr, _ := f.starter.first()
	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	return string(data)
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
	if _, sess := f.starter.first(); sess.log() != callsEnded {
		t.Fatalf("session calls = %q, want %q", sess.log(), callsEnded)
	}
	if got := streamedText(t, f); !strings.HasSuffix(got, rest) {
		t.Fatalf("the turn's end wasn't streamed before the session ended:\n%s", got[max(0, len(got)-300):])
	}
	if f.reports.count("still running") != 1 || n.count() != 1 {
		t.Fatalf("reports %q, %d notices", f.reports.all(), n.count())
	}
}

// A turn running at exit that then writes nothing for Config.TurnIdle is
// left: the stream stops, open, and the terminal hears so.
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
