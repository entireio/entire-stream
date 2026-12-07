package console

import (
	"errors"
	"io"
	"net"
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
// without that line, the last line; without a log, nothing.
func TestEndSummary(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "run.log")
	if got := endSummary(path); got != nil {
		t.Fatalf("no log: %q", got)
	}
	if err := os.WriteFile(path, []byte("earlier run\nlast\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := endSummary(path); !slices.Equal(got, []string{"last"}) {
		t.Fatalf("no run's end: %q", got)
	}
	log := "earlier run\n2026-12-05T10:00:00Z streamed claude:x: 3 events\n2026-12-05T10:00:00Z " + agentrun.RunEnded + "\n" +
		"session x: open, 2 of 3 events acked (the next run sends the rest)\ndetails: " + path + "\n"
	if err := os.WriteFile(path, []byte(log), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, want := endSummary(path), []string{"session x: open, 2 of 3 events acked (the next run sends the rest)", "details: " + path}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	// a later run that started and never ended (it crashed): its last line
	log += "2026-12-05T10:01:00Z entire-stream dev (pid 7): " + agentrun.RunStarted + "\n2026-12-05T10:01:01Z crashed here\n"
	if err := os.WriteFile(path, []byte(log), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := endSummary(path); !slices.Equal(got, []string{"2026-12-05T10:01:01Z crashed here"}) {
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
	if want := "running on evil\\u202e^G: end it there with /exit, then try again\n"; out.String() != want {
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
	if err := os.WriteFile(path, []byte("older\nclaude: \u202eevil \u200b\x1b[2K\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	printDelivery(&out, finishExited, path)
	if want := `claude: \u202eevil \u200b^[[2K` + "\n"; out.String() != want {
		t.Fatalf("printed %q, want %q", out.String(), want)
	}
}

// A host gone without a word (it crashed) leaves the terminal with how to
// resume the session.
func TestHostGoneSaysHowToResume(t *testing.T) {
	t.Parallel()
	conn, host := net.Pipe()
	_ = host.Close()
	in, typed := io.Pipe()
	defer typed.Close()
	sig := &terminalSignals{interrupts: make(chan os.Signal), terminated: make(chan os.Signal)}
	ended, err := runView("claude", testSession, conn, in, io.Discard, sig)
	if ended || !errors.Is(err, errHostGone) || !strings.Contains(err.Error(), "resume it with `entire stream claude:"+testSession+" --console`") {
		t.Fatalf("ended %v, %v", ended, err)
	}
}

// The delivery line is the log's summary once the host exited, else where
// to look.
func TestPrintDelivery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "run.log")
	if err := os.WriteFile(path, []byte("older\nstreamed claude:x: 3 events\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	printDelivery(&out, finishExited, path)
	if out.String() != "streamed claude:x: 3 events\n" {
		t.Fatalf("exited: %q", out.String())
	}
	out.Reset()
	printDelivery(&out, finishTimedOut, path)
	if want := "still sending the session's last events to Entire; see " + path + "\n"; out.String() != want {
		t.Fatalf("timed out: %q", out.String())
	}
}
