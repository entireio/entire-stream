//go:build unix

package agentrun

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// SIGTERM or SIGHUP (the terminal closed) ends the session as /exit does:
// the agent is ended, never left behind.
func TestRunConsoleEndsOnSIGTERMAndSIGHUP(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			r := startConsole(t)
			r.running(t)
			if err := syscall.Kill(syscall.Getpid(), sig); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-r.done:
				r.done <- err // for the cleanup
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%v did not end the session", sig)
			}
			select {
			case <-r.driver.Done():
			default:
				t.Fatal("the agent was left running")
			}
		})
	}
}

// flakyListener fails its first Accepts as a full file table does.
type flakyListener struct {
	net.Listener

	fails atomic.Int32
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if l.fails.Add(-1) >= 0 {
		return nil, &net.OpError{Op: "accept", Net: "unix", Err: os.NewSyscallError("accept", syscall.EMFILE)}
	}
	return l.Listener.Accept()
}

// A failed accept (EMFILE) doesn't stop the host taking terminals; only
// the listener's close does.
func TestAcceptTerminalsOutlivesAFailedAccept(t *testing.T) {
	socket := filepath.Join(shortTempDir(t), "x.sock")
	inner, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ln := &flakyListener{Listener: inner}
	ln.fails.Store(3)
	attached := make(chan net.Conn, 1)
	done := make(chan struct{})
	go func() {
		acceptTerminals(ln, NewStatus(io.Discard, "Claude", claudeProgram, ""), func(c net.Conn) { attached <- c })
		close(done)
	}()
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	select {
	case c := <-attached:
		_ = c.Close()
	case <-time.After(10 * time.Second):
		t.Fatal("no terminal attached after a failed accept")
	}
	_ = ln.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("acceptTerminals still runs on a closed listener")
	}
}

// Ctrl-C (SIGINT) is the terminal's interrupt from the start: one that
// comes while the agent starts interrupts, and never kills the command
// (which would leave the agent behind).
func TestRunConsoleTakesSIGINTFromTheStart(t *testing.T) {
	d := newFakeDriver()
	d.onStart = func() {
		if err := syscall.Kill(syscall.Getpid(), syscall.SIGINT); err != nil {
			panic(err)
		}
	}
	r := startConsoleIn(t, streamtest.Checkout(t), d)
	r.waitOut(t, "· Nothing to interrupt; /exit ends the session\n")
}
