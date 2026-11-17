package agentrun

import (
	"bytes"
	"fmt"
	"github.com/entireio/entire-stream/internal/livestream"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The programs of the agents whose runs these tests stand in for, which
// name their logs.
const (
	claudeProgram = "claude"
	piProgram     = "pi"
	droidProgram  = "droid"
	cursorProgram = "cursor"
)

// The agents' refusals of their session's file (pi.NotStreaming,
// droid.NotStreaming, cursor.NotStreaming).
const (
	piNotStreaming     = "Not streaming Pi session"
	droidNotStreaming  = "Not streaming Droid session"
	cursorNotStreaming = "Not streaming Cursor session"
)

// The log moves aside past maxLogBytes, and lines that mean streaming
// stopped are kept for the summary.
func TestStatusLogRotatesAndKeepsStops(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "stream.log")
	var term bytes.Buffer
	s := NewStatus(&term, "Claude", claudeProgram, "")
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", 1000)
	for range 1100 {
		s.Line(long)
	}
	s.Line("live stream s1 stopped: refused")
	if term.Len() != 0 {
		t.Fatalf("terminal got %d bytes while logging", term.Len())
	}
	for _, p := range []string{path, path + ".1"} {
		if info, err := os.Stat(p); err != nil || info.Size() > maxLogBytes {
			t.Fatalf("%s: %v %v", p, info, err)
		}
	}
	s.Summary(nil, t.TempDir(), false)
	if !strings.Contains(term.String(), "live stream s1 stopped: refused") {
		t.Fatalf("summary = %q", term.String())
	}
}

// Lines written before the log opens (a resumed session starts streaming
// before the agent does) start it, after the version; lines while and after
// the agent ran follow, and the summary ends the log. None reaches the
// terminal: the run went well.
func TestStatusLogRecordsTheWholeRun(t *testing.T) {
	t.Parallel()
	const started = "Streaming Claude session c1"
	path := filepath.Join(t.TempDir(), "run.log")
	var term bytes.Buffer
	s := NewStatus(&term, "Claude", claudeProgram, "")
	s.Line(started)
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	s.Line("while claude runs")
	s.Line("after claude exited")
	s.Summary(nil, t.TempDir(), false)
	s.Line("after the summary")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, l := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		_, msg, _ := strings.Cut(l, " ") // drop the timestamp
		got = append(got, msg)
	}
	want := []string{fmt.Sprintf("entire-stream %s (pid %d): %s", Version(), os.Getpid(), runStarted), started, "while claude runs", "after claude exited", "no Claude session was streamed", runEnded}
	if !slices.Equal(got, want) {
		t.Errorf("log lines = %q, want %q", got, want)
	}
	if term.Len() != 0 {
		t.Errorf("terminal = %q, want nothing", term.String())
	}
}

// A log that opens only once the agent wrote its file (a new Pi, Droid,
// Cursor or Codex session) still reads in time order: its header is stamped
// when the run's first line was, not when the log opened.
func TestStatusLogOpenedLateStaysInOrder(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "run.log")
	s := NewStatus(io.Discard, "Codex", "codex", "")
	// Windows can't remove the TempDir while the log or its directory is open.
	t.Cleanup(func() { s.mu.Lock(); defer s.mu.Unlock(); s.closeLog() })
	s.Line("Waiting for the new session's file")
	time.Sleep(1100 * time.Millisecond) // the log's stamps are whole seconds
	s.Line("Found the new session")
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var stamps []string
	for _, l := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		stamp, _, _ := strings.Cut(l, " ")
		stamps = append(stamps, stamp)
	}
	if !slices.IsSorted(stamps) || len(stamps) != 3 || stamps[0] != stamps[1] {
		t.Errorf("log stamps = %q, want the header stamped as the first line and all in order", stamps)
	}
}

// A problem (a stream stopped) reaches the terminal after the run, with
// where the log is; the lines that went well don't.
func TestSummaryPrintsProblemsOnly(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "claude-c1.log")
	var term bytes.Buffer
	s := NewStatus(&term, "Claude", claudeProgram, "")
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	s.Line("Streaming Claude session c1")
	s.Line("live stream c1 stopped: session_too_large")
	s.Summary(nil, t.TempDir(), false)
	want := "live stream c1 stopped: session_too_large\n" + "details: " + path + "\n"
	if term.String() != want {
		t.Errorf("terminal = %q, want %q", term.String(), want)
	}
}

// A stream that starts after a retry takes its start failures, and for an
// agent that follows one session (Pi, Droid, Cursor) its refusals, out of
// the summary; another session's stay.
func TestSummaryDropsFailuresAStartRetried(t *testing.T) {
	t.Parallel()
	for _, a := range []struct{ agent, notStreaming string }{
		{"Claude", ""},
		{"Pi", piNotStreaming},
		{"Droid", droidNotStreaming},
		{"Cursor", cursorNotStreaming},
	} {
		var term bytes.Buffer
		s := NewStatus(&term, a.agent, strings.ToLower(a.agent), a.notStreaming)
		if err := s.toLog(filepath.Join(t.TempDir(), "stream.log")); err != nil {
			t.Fatal(err)
		}
		lines := []string{
			a.agent + " session s1: cannot start its stream: state locked",
			a.agent + " session s2: cannot start its stream: state locked",
		}
		if a.notStreaming != "" {
			lines = append(lines, a.notStreaming+" file /x: it is a symbolic link or not a regular file.")
		}
		for _, l := range append(lines, "Streaming "+a.agent+" session s1") {
			s.Line(l)
		}
		s.Summary(nil, filepath.Join(t.TempDir(), "none.json"), false)
		out := term.String()
		if strings.Contains(out, "s1: cannot start") || strings.Contains(out, "Not streaming") || !strings.Contains(out, "s2: cannot start") {
			t.Errorf("%s: summary keeps a retried start's failures, or drops another session's:\n%s", a.agent, out)
		}
	}
}

// An agent's refusal of its session's file (Pi's, Droid's, Cursor's
// notStreaming) reaches the summary; Claude's "Not streaming" lines (a
// subagent past the limit, a linked transcript) don't.
func TestStopsStreamingKeepsRefusals(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		msg, notStreaming string
		want              bool
	}{
		{"Not streaming Pi session file /x: the first entry is not a Pi session header.", piNotStreaming, true},
		{"Not streaming Droid session file /x: the first line is not a Droid session header.", droidNotStreaming, true},
		{"Not streaming Cursor session k1 (/x): it is a symbolic link or not a regular file.", cursorNotStreaming, true},
		{"Not streaming Claude session abc: its transcript is not a regular file (symlinks are refused).", "", false},
		{"Not streaming more Claude subagents of session abc: the limit is 256.", "", false},
		{"retrying in 2s", piNotStreaming, false},
		{"Claude session c1: cannot start its stream: state locked", "", true},
		// The heads-up's lines: server data, and its own stop.
		{`heads-up: "bob"'s live session also edited "notes/why it stopped: a.md" 3 min ago and is still running. (session o1)`, "", false},
		{"heads-up off: overlaps of session s1: " + livestream.ErrUnauthorized.Error(), "", false},
		{"heads-up: cannot ask for overlaps (retrying): Gave up sending", "", false},
	} {
		if got := stopsStreaming(tt.msg, tt.notStreaming); got != tt.want {
			t.Errorf("stopsStreaming(%q, %q) = %v, want %v", tt.msg, tt.notStreaming, got, tt.want)
		}
	}
}

// The heads-up's lines stay in the log: the summary doesn't report them as
// the stream failing, however their server data reads.
func TestSummaryLeavesOutTheHeadsUp(t *testing.T) {
	t.Parallel()
	var term bytes.Buffer
	s := NewStatus(&term, "Claude", "claude", "")
	if err := s.toLog(filepath.Join(t.TempDir(), "stream.log")); err != nil {
		t.Fatal(err)
	}
	s.Line(`heads-up: "bob"'s live session also edited "notes/why it stopped: a.md" 3 min ago and is still running. (session o1)`)
	s.Line("heads-up off: overlaps of session s1: " + livestream.ErrUnauthorized.Error())
	s.Summary(nil, filepath.Join(t.TempDir(), "none.json"), false)
	if out := term.String(); strings.Contains(out, "heads-up") {
		t.Fatalf("the summary reports the heads-up:\n%s", out)
	}
}

// With KeepRefusals (Codex), a stream's start or restart leaves the
// agent's refusals in the summary: they concern other files and sessions
// (a continuation left out, another session of the folder).
func TestStatusKeepRefusals(t *testing.T) {
	t.Parallel()
	var term bytes.Buffer
	s := NewStatus(&term, "Codex", "codex", "Not streaming Codex session")
	s.KeepRefusals()
	s.Line("Not streaming Codex session A: its file rollout-x_B.jsonl is left out: it ran in /elsewhere, outside the checkout")
	s.Line("Streaming Codex session A")
	s.Line("Not streaming Codex session B: another Codex session started in /r (codex's /new, or another codex); this run streams A.")
	s.Line("Streaming Codex session A") // restarted on the combined log
	s.Summary(nil, t.TempDir(), false)
	for _, want := range []string{"is left out", "another Codex session started"} {
		if !strings.Contains(term.String(), want) {
			t.Errorf("the summary lacks %q:\n%s", want, term.String())
		}
	}
}
