package agentrun

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
)

// attached runs windDown as Attach does (no grace before the first Ctrl-C,
// the wind-up closing end), with a follow that, once end closes, takes a
// moment to close its session unless ctx ends first; it sends sigs gap
// apart and reports what the follow saw.
func attached(t *testing.T, gap time.Duration, sigs ...os.Signal) (ended, cancelled bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	end := make(chan struct{})
	signals := make(chan os.Signal, 8)
	type seen struct{ ended, cancelled bool }
	saw := make(chan seen, 1)
	observed := make(chan error, 1)
	go func() {
		select {
		case <-end:
			select {
			case <-ctx.Done():
				saw <- seen{ended: true, cancelled: true}
			case <-time.After(gap + time.Second):
				saw <- seen{ended: true}
			}
		case <-ctx.Done():
			saw <- seen{cancelled: true}
		}
		observed <- nil
	}()
	done := make(chan error, 1)
	go func() {
		done <- windDown(signals, nil, observed, time.Time{}, func() { close(end) }, cancel, NewStatus(io.Discard, "Agent", "agent", ""), nil)
	}()
	for i, sig := range sigs {
		if i > 0 {
			time.Sleep(gap)
		}
		signals <- sig
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("windDown did not return")
	}
	s := <-saw
	return s.ended, s.cancelled
}

// An attached stream's first Ctrl-C closes its session: end closes and the
// follow is left to close it.
func TestAttachedCtrlCClosesTheSession(t *testing.T) {
	ended, cancelled := attached(t, 0, os.Interrupt)
	if !ended || cancelled {
		t.Fatalf("ended = %v, cancelled = %v; want end closed and the follow left to close the session", ended, cancelled)
	}
}

// A second Ctrl-C past InterruptGrace stops at once, leaving the stream open.
func TestAttachedSecondCtrlCStopsAtOnce(t *testing.T) {
	ended, cancelled := attached(t, InterruptGrace+300*time.Millisecond, os.Interrupt, os.Interrupt)
	if !ended || !cancelled {
		t.Fatalf("ended = %v, cancelled = %v; want both", ended, cancelled)
	}
}

// Ctrl-C pressed twice from habit is one press.
func TestAttachedDoubleCtrlCStillCloses(t *testing.T) {
	ended, cancelled := attached(t, 300*time.Millisecond, os.Interrupt, os.Interrupt)
	if !ended || cancelled {
		t.Fatalf("ended = %v, cancelled = %v; want end closed and nothing cancelled", ended, cancelled)
	}
}

// SIGTERM or SIGHUP (`/entire stream off`, a closed terminal) stops at
// once and leaves the stream open, to resume.
func TestAttachedTerminationStopsAtOnce(t *testing.T) {
	for _, sig := range []os.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			ended, cancelled := attached(t, 0, sig)
			if ended || !cancelled {
				t.Fatalf("ended = %v, cancelled = %v; want the follow cancelled only", ended, cancelled)
			}
		})
	}
}

// The follow's own error is windDown's.
func TestWindDownReturnsTheFollowError(t *testing.T) {
	observed := make(chan error, 1)
	want := errors.New("watch failed")
	observed <- want
	if err := windDown(make(chan os.Signal), nil, observed, time.Time{}, func() {}, func() {}, NewStatus(io.Discard, "Agent", "agent", ""), nil); !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

// The host closing attach's stdin (--end-on-stdin-eof: its session ended,
// or it died) closes the session as a first Ctrl-C does; a SIGTERM after
// it still stops at once.
func TestWindDownEndedClosesTheSession(t *testing.T) {
	for _, tc := range []struct {
		name          string
		then          os.Signal
		wantCancelled bool
	}{{"alone", nil, false}, {"then SIGTERM", syscall.SIGTERM, true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			end, ended := make(chan struct{}), make(chan struct{})
			signals := make(chan os.Signal, 1)
			observed := make(chan error, 1)
			cancelled := make(chan bool, 1)
			go func() {
				<-end
				if tc.then != nil {
					signals <- tc.then
				}
				select {
				case <-ctx.Done():
					cancelled <- true
				case <-time.After(time.Second):
					cancelled <- false
				}
				observed <- nil
			}()
			close(ended)
			if err := windDown(signals, ended, observed, time.Time{}, func() { close(end) }, cancel, NewStatus(io.Discard, "Agent", "agent", ""), nil); err != nil {
				t.Fatal(err)
			}
			if got := <-cancelled; got != tc.wantCancelled {
				t.Fatalf("cancelled = %v, want %v", got, tc.wantCancelled)
			}
		})
	}
}

func TestEndWorkerWatch(t *testing.T) {
	saved := endDeadline
	endDeadline = 200 * time.Millisecond
	t.Cleanup(func() { endDeadline = saved })
	watch := func(t *testing.T) (ended chan struct{}, front *os.File, cancelled chan struct{}) {
		t.Helper()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
		ended, cancelled = make(chan struct{}), make(chan struct{})
		go endWorkerWatch(ended, r, sync.OnceFunc(func() { close(cancelled) }))
		return ended, w, cancelled
	}
	isCancelled := func(c chan struct{}, within time.Duration) bool {
		select {
		case <-c:
			return true
		case <-time.After(within):
			return false
		}
	}
	t.Run("the front killed with stdin open stops at once", func(t *testing.T) {
		_, front, cancelled := watch(t)
		_ = front.Close()
		if !isCancelled(cancelled, 100*time.Millisecond) {
			t.Fatal("not cancelled")
		}
	})
	t.Run("the front gone after stdin's end lets the close run, to the deadline", func(t *testing.T) {
		ended, front, cancelled := watch(t)
		close(ended)
		time.Sleep(20 * time.Millisecond)
		_ = front.Close()
		if isCancelled(cancelled, 100*time.Millisecond) {
			t.Fatal("cancelled before the deadline")
		}
		if !isCancelled(cancelled, time.Second) {
			t.Fatal("not cancelled at the deadline")
		}
	})
}
