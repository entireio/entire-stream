//go:build unix

package agentrun

import (
	"context"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"
)

// launchExited runs an agent that exits at once, with a Follow that stays
// in the wind-down until ctx ends or, past its end, quit closes; it sends
// sigs to this process once the agent has exited, InterruptGrace apart
// from its exit, and returns what the follow saw.
func launchExited(t *testing.T, sigs ...syscall.Signal) (quitClosed, cancelled bool) {
	t.Helper()
	ch := make(chan os.Signal, 8) // keeps a signal Launch doesn't take from killing the test
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(ch)
	quit := make(chan struct{})
	ended := make(chan struct{})
	type seen struct{ quit, cancelled bool }
	saw := make(chan seen, 1)
	done := make(chan error, 1)
	go func() {
		done <- Launch(t.Context(), LaunchConfig{
			Bin: "/bin/sh", Args: []string{"-c", "exit 0"},
			Dir: t.TempDir(), In: strings.NewReader(""), Out: io.Discard, Errout: io.Discard,
			Program: "agent", Status: NewStatus(io.Discard, "Agent", "agent", ""),
			Quit: quit,
			Follow: func(ctx context.Context, end <-chan struct{}) error {
				<-end
				close(ended)
				select {
				case <-quit:
					// Closing the session takes a moment; a second signal
					// may cut it short.
					select {
					case <-ctx.Done():
						saw <- seen{quit: true, cancelled: true}
					case <-time.After(time.Second):
						saw <- seen{quit: true}
					}
				case <-ctx.Done():
					saw <- seen{cancelled: true}
				case <-time.After(10 * time.Second):
					saw <- seen{}
				}
				return nil
			},
		})
	}()
	<-ended
	time.Sleep(InterruptGrace + 200*time.Millisecond) // past the presses that quit the agent
	for _, sig := range sigs {
		if err := syscall.Kill(os.Getpid(), sig); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Launch did not return")
	}
	s := <-saw
	return s.quit, s.cancelled
}

// Once the agent has exited, a Ctrl-C asks the follow to close its session
// now (Quit), not to stop leaving it open: whoever presses it is done with
// the session.
func TestCtrlCAfterExitClosesTheSession(t *testing.T) {
	quit, cancelled := launchExited(t, syscall.SIGINT)
	if !quit || cancelled {
		t.Fatalf("quit = %v, cancelled = %v; want Quit closed and the follow left to close the session", quit, cancelled)
	}
}

// A second Ctrl-C stops the streams at once, leaving them open.
func TestSecondCtrlCAfterExitStopsAtOnce(t *testing.T) {
	quit, cancelled := launchExited(t, syscall.SIGINT, syscall.SIGINT)
	if !quit || !cancelled {
		t.Fatalf("quit = %v, cancelled = %v; want both", quit, cancelled)
	}
}

// A SIGTERM or SIGHUP after the agent exited stops the streams at once:
// whoever sent it kills `entire` a few seconds later.
func TestTerminationAfterExitStopsAtOnce(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			quit, cancelled := launchExited(t, sig)
			if quit || !cancelled {
				t.Fatalf("quit = %v, cancelled = %v; want the follow cancelled only", quit, cancelled)
			}
		})
	}
}
