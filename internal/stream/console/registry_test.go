package console

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// The registry finds a running host and ignores one whose process is gone,
// whose entry it leaves: a lookup only reads.
func TestRegistryIgnoresAHostThatIsGone(t *testing.T) {
	shortRunDir(t)
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	socket := socketPath(dir, testSession)
	release, err := claimSocket(socket) // as a running host holds it
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, Socket: socket, PID: os.Getpid(), Started: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if e, ok := findHost(testSession); !ok || e.PID != os.Getpid() {
		t.Fatalf("findHost = %+v, %v", e, ok)
	}
	gone := exitedProcess(t)
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, Socket: socket, PID: gone}); err != nil {
		t.Fatal(err)
	}
	if _, ok := findHost(testSession); ok {
		t.Fatal("a host whose process is gone was found")
	}
	if !hostRanHere(testSession) {
		t.Fatal("the lookup removed its entry")
	}
}

// A reattached terminal waits for the host of the session it ended, as the
// first terminal does: until the process is gone, the person's Ctrl-C, or
// the bound.
func TestAwaitPID(t *testing.T) {
	gone := exitedProcess(t)
	if got := awaitPID(gone, nil, time.Minute, time.Millisecond); got != finishExited {
		t.Fatalf("a process that is gone: %v, want exited", got)
	}
	interrupts := make(chan os.Signal, 1)
	interrupts <- os.Interrupt
	if got := awaitPID(os.Getpid(), interrupts, time.Minute, time.Hour); got != finishInterrupted {
		t.Fatalf("Ctrl-C: %v, want interrupted", got)
	}
	if got := awaitPID(os.Getpid(), nil, time.Millisecond, time.Hour); got != finishTimedOut {
		t.Fatalf("a host that runs on: %v, want timed out", got)
	}
}

// The delivery line is the log's summary once the host exited, else where
// to look.
func TestPrintDelivery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "run.log")
	if err := os.WriteFile(path, []byte("older\nx (pid 7): "+agentrun.RunStarted+"\nstreamed claude:x: 3 events\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	printDelivery(&out, finishExited, path, 7)
	if out.String() != "streamed claude:x: 3 events\n" {
		t.Fatalf("exited: %q", out.String())
	}
	out.Reset()
	printDelivery(&out, finishTimedOut, path, 7)
	if want := "still sending the session's last events to Entire; see " + path + "\n"; out.String() != want {
		t.Fatalf("timed out: %q", out.String())
	}
}
