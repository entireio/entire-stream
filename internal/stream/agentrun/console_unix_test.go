//go:build unix

package agentrun

import (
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
