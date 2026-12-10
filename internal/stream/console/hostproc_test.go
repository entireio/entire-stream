package console

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// The command's wait for a host whose session ended: it ends when the host
// does, at the user's Ctrl-C, or at the bound, each said apart.
func TestAwaitHost(t *testing.T) {
	t.Parallel()
	exited := make(chan struct{})
	close(exited)
	if got := awaitHost(exited, nil, time.Hour); got != finishExited {
		t.Fatalf("an exited host: %v", got)
	}
	interrupts := make(chan os.Signal, 1)
	interrupts <- os.Interrupt
	if got := awaitHost(make(chan struct{}), interrupts, time.Hour); got != finishInterrupted {
		t.Fatalf("Ctrl-C: %v", got)
	}
	if got := awaitHost(make(chan struct{}), nil, time.Millisecond); got != finishTimedOut {
		t.Fatalf("a host that doesn't exit: %v", got)
	}
}

// A session id that is empty or not a session id is refused with a clear
// error, not a log named after nothing.
func TestStartHostRefusesAnInvalidSessionID(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"", "../x", "a b"} {
		_, _, err := StartHost(t.Context(), StartConfig{Repo: t.TempDir(), Program: claudeNames.Program, SessionID: id})
		if err == nil || !strings.Contains(err.Error(), "not a valid session id") {
			t.Fatalf("session id %q: %v", id, err)
		}
	}
	if _, err := openLog(""); err == nil || !strings.Contains(err.Error(), "no log") {
		t.Fatalf("openLog(\"\"): %v", err)
	}
	if _, err := openLog(filepath.Join(t.TempDir(), "x.log")); err != nil {
		t.Fatalf("a good path: %v", err)
	}
}

// A host told to end while it starts doesn't start the agent.
func TestEndedBy(t *testing.T) {
	t.Parallel()
	signals := make(chan os.Signal, 1)
	if err := endedBy(signals); err != nil {
		t.Fatalf("no signal: %v", err)
	}
	signals <- os.Interrupt
	if err := endedBy(signals); err == nil || !strings.Contains(err.Error(), "before it started the agent") {
		t.Fatalf("a signal: %v", err)
	}
}

// The host's end summary is every line after its run's end in the log (a
// problem and where the details are, too), not only the log's last line;
// its part's last line when its run never ended; and only ever its own
// run's lines (its "(pid N): streaming started" starts them, its "(pid N):
// streaming ended" ends them): nothing without a log or without its start,
// so a stale line of an earlier run (one refused, or a crashed host's) is
// never shown as this run's, nor a line of a run refused while it ran.
func TestEndSummary(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "run.log")
	write := func(log string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(log), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	started := func(pid int) string {
		return fmt.Sprintf("2026-12-05T10:00:00Z entire-stream dev (pid %d): %s\n", pid, agentrun.RunStarted)
	}
	ended := func(pid int) string {
		return fmt.Sprintf("2026-12-05T10:00:09Z (pid %d): %s\n", pid, agentrun.RunEnded)
	}
	if got := endSummary(path, 7); got != nil {
		t.Fatalf("no log: %q", got)
	}
	// an earlier refused run's part, then nothing of this run (pid 7)
	refused := started(5) + "2026-12-05T10:00:00Z not streaming: already streamed\n" + ended(5) + "Error: session x is already being streamed\n"
	write(refused)
	if got := endSummary(path, 7); got != nil {
		t.Fatalf("no run of its own: %q", got)
	}
	this := started(7) + "2026-12-05T10:00:01Z streamed claude:x: 3 events\n" + ended(7) +
		"session x: open, 2 of 3 events acked (the next run sends the rest)\ndetails: " + path + "\n"
	write(refused + this)
	if got, want := endSummary(path, 7), []string{"session x: open, 2 of 3 events acked (the next run sends the rest)", "details: " + path}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	// a later run's lines don't end this run's summary
	write(refused + this + started(9) + "2026-12-05T10:01:01Z later\n")
	if got, want := endSummary(path, 7), []string{"session x: open, 2 of 3 events acked (the next run sends the rest)", "details: " + path}; !slices.Equal(got, want) {
		t.Fatalf("with a later run: got %q, want %q", got, want)
	}
	// a run refused while this one ran (another terminal's start: its
	// start, end and error inside this run's part) is not this run's end
	refusedHere := started(9) + "2026-12-05T10:00:02Z not streaming: already streamed\n" + ended(9) + "Error: session x is already being streamed by pid 7\n"
	write(refused + started(7) + "the console's socket path is too long\n" + refusedHere +
		"2026-12-05T10:00:03Z streamed claude:x: 3 events\n" + ended(7) + "streamed claude:x: 3 events delivered; the stream is closed\n")
	if got, want := endSummary(path, 7), []string{"streamed claude:x: 3 events delivered; the stream is closed"}; !slices.Equal(got, want) {
		t.Fatalf("with a run refused while it ran: got %q, want %q", got, want)
	}
	// an end with nothing after it: nothing to say
	write(refused + started(7) + ended(7))
	if got := endSummary(path, 7); got != nil {
		t.Fatalf("an empty summary: %q", got)
	}
	// this run started and never ended (it crashed): its last line
	write(refused + started(7) + "2026-12-05T10:01:01Z crashed here\n")
	if got := endSummary(path, 7); !slices.Equal(got, []string{"2026-12-05T10:01:01Z crashed here"}) {
		t.Fatalf("a run that never ended: %q", got)
	}
}

// What the host's handshake brings to the terminal is escaped: its notices,
// its error (which can quote the server or the agent) and a refusal it
// garbled; a refusal printed escapes its values (the server's machine).
func TestHandshakeIsEscaped(t *testing.T) {
	t.Parallel()
	var notices strings.Builder
	if _, _, end, err := handshakeLine(hsNotice+"wait\u202eing\x1b[2K", &notices); end || err != nil || notices.String() != `wait\u202eing^[[2K`+"\n" {
		t.Fatalf("notice: end %v, printed %q", end, notices.String())
	}
	if _, _, end, err := handshakeLine(hsError+"server answered 403: no\u2066pe\u200b", nil); !end || err == nil || err.Error() != `server answered 403: no\u2066pe\u200b` {
		t.Fatalf("error: end %v, %q", end, err)
	}
	if _, _, _, err := handshakeLine(hsFailed+"{\u202e", nil); err == nil || strings.ContainsRune(err.Error(), '\u202e') {
		t.Fatalf("garbled refusal: %q", err)
	}
	socket, f, end, err := handshakeLine(hsFailed+`{"kind":"already_running","machine":"evil\u202e\u0007"}`, nil)
	if socket != "" || f == nil || !end || err != nil {
		t.Fatalf("refusal: %q %+v %v %v", socket, f, end, err)
	}
	var out strings.Builder
	PrintFailure(&out, *f, claudeNames)
	if want := "running on evil\\u202e^G: reattach there with `entire stream claude: --console`, or End it from the session's page\n"; out.String() != want {
		t.Fatalf("printed %q, want %q", out.String(), want)
	}
	if socket, f, end, err := handshakeLine(hsReady+"/run/s.sock", nil); socket != "/run/s.sock" || f != nil || !end || err != nil {
		t.Fatalf("ready: %q %+v %v %v", socket, f, end, err)
	}
}

// Why a host ended before its handshake, its log's last line, is escaped:
// the agent's stderr may end the log.
func TestLastLineIsEscaped(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "run.log")
	if err := os.WriteFile(path, []byte("earlier\nclaude: bad \u202eflag\x1b[31m\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, want := lastLine(path), `claude: bad \u202eflag^[[31m`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// The delivery summary a terminal prints from the host's log is escaped:
// the agent's stderr may be in it.
func TestPrintDeliveryIsEscaped(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "run.log")
	log := "older\n2026-12-05T10:00:00Z entire-stream dev (pid 7): " + agentrun.RunStarted + "\nclaude: \u202eevil \u200b\x1b[2K\n"
	if err := os.WriteFile(path, []byte(log), 0o600); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	printDelivery(&out, finishExited, path, 7)
	if want := `claude: \u202eevil \u200b^[[2K` + "\n"; out.String() != want {
		t.Fatalf("printed %q, want %q", out.String(), want)
	}
}
