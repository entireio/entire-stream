package agentrun

import (
	"bytes"
	"fmt"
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
	s.Summary(nil, t.TempDir())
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
	s.Summary(nil, t.TempDir())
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
	s.Summary(nil, t.TempDir())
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
		s.Summary(nil, filepath.Join(t.TempDir(), "none.json"))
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
	} {
		if got := stopsStreaming(tt.msg, tt.notStreaming); got != tt.want {
			t.Errorf("stopsStreaming(%q, %q) = %v, want %v", tt.msg, tt.notStreaming, got, tt.want)
		}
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
	s.Summary(nil, t.TempDir())
	for _, want := range []string{"is left out", "another Codex session started"} {
		if !strings.Contains(term.String(), want) {
			t.Errorf("the summary lacks %q:\n%s", want, term.String())
		}
	}
}

// saveState writes session id's stream state in repo, as livestream saves
// it (its file name escaped the same way).
func saveState(t *testing.T, repo, id, stream string, seq, ack int, closed bool) {
	t.Helper()
	dir := filepath.Join(repo, StreamsDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	name := strings.ReplaceAll(id, ":", "%3A") + ".json"
	state := fmt.Sprintf(`{"sessionId":%q,"streamId":%q,"lastSeq":%d,"lastAck":%d,"format":"f","closed":%t}`, id, stream, seq, ack, closed)
	if err := os.WriteFile(filepath.Join(dir, name), []byte(state), 0o600); err != nil {
		t.Fatal(err)
	}
}

// Stream IDs the summary tests save: the run's, and an earlier one.
const (
	earlierStream = "01M6RDTW2WN493HWHRB3QPXHW4"
	thisStream    = "01M6RDTW2WN493HWHRB3QPXHW5"
)

// A root session closed with a subagent left open (its turn running at a
// Ctrl-C) and another never found: the terminal shows the subagent's
// stream open and the other's refusal, then, last, the root's closing
// line, its count the subagent's included.
func TestSummaryClosesTheRootBesideAnOpenSubagent(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	var term bytes.Buffer
	s := NewStatus(&term, "Codex", "codex", "Not streaming Codex session")
	s.KeepRefusals()
	if err := s.toLog(filepath.Join(t.TempDir(), "codex.log")); err != nil {
		t.Fatal(err)
	}
	s.baseline(repo)
	saveState(t, repo, "r1", thisStream, 5, 5, true)
	saveState(t, repo, "r1:agent:c1", thisStream, 1, 1, false)
	s.Line("Not streaming Codex session r1's subagent c2: its saved file was never found.")
	s.Summary([]string{"r1", "r1:agent:c1"}, repo)
	lines := strings.Split(strings.TrimSuffix(term.String(), "\n"), "\n")
	last := lines[len(lines)-1]
	if !strings.Contains(term.String(), "session r1:agent:c1: open (the next run resumes it), 1 event acked\n") ||
		!strings.Contains(term.String(), "Not streaming Codex session r1's subagent c2") ||
		!strings.HasPrefix(last, "streamed codex:r1: 6 events (including 1 subagent's) delivered in ") || !strings.HasSuffix(last, "; the stream is closed") {
		t.Fatalf("terminal:\n%s", term.String())
	}
}

// A session closed before, streamed again on a new stream (a resumed
// subagent already closed): its closing line says how many of the events
// were sent again, the earlier stream's session.close not among them (the
// new stream's event at its seq is a new one).
func TestSummaryCountsResentEvents(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	var term bytes.Buffer
	s := NewStatus(&term, "Codex", "codex", "")
	saveState(t, repo, "r1", earlierStream, 4, 4, true)
	saveState(t, repo, "r1:agent:c1", earlierStream, 3, 3, true)
	s.baseline(repo)
	saveState(t, repo, "r1", earlierStream, 4, 4, true) // not streamed again
	saveState(t, repo, "r1:agent:c1", thisStream, 3, 3, true)
	s.Summary([]string{"r1", "r1:agent:c1"}, repo)
	if !strings.HasPrefix(term.String(), "streamed codex:r1: 3 events (including 1 subagent's and 2 resent) delivered in ") {
		t.Fatalf("terminal:\n%s", term.String())
	}
}
