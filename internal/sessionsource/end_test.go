package sessionsource

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// hangingSession's Flush waits for its context.
type hangingSession struct{}

func (hangingSession) Changed() {}
func (hangingSession) Ended()   {}
func (hangingSession) Stop()    {}
func (hangingSession) Flush(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// A flush cut short by its own timeout is a timeout; one cut short because
// the caller's context ended, by cancel or by deadline, was stopped.
func TestEndTellsStoppedFromTimedOut(t *testing.T) {
	t.Parallel()
	expired, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	cancelled, stop := context.WithCancel(t.Context())
	stop()
	for _, tt := range []struct {
		name    string
		ctx     context.Context
		timeout time.Duration
		want    string
	}{
		{"timeout", t.Context(), 20 * time.Millisecond, "Gave up sending"},
		{"caller's deadline", expired, time.Minute, "Stopped sending"},
		{"caller cancelled", cancelled, time.Minute, "Stopped sending"},
	} {
		var lines []string
		End(tt.ctx, tt.timeout, func(l string) { lines = append(lines, l) }, "s1", []Named{{Name: "s1", Session: hangingSession{}}})
		if len(lines) != 1 || !strings.HasPrefix(lines[0], tt.want) {
			t.Errorf("%s: reported %q, want %q", tt.name, lines, tt.want)
		}
	}
}

// The flush results End waits for, with its context ended before it looks
// (a flush stopped by it has returned, and Done is ready too: either may
// be picked): reported as the end itself, once, never as "not all sent";
// stopped when the caller's context ended, given up when only the
// timeout's did. A flush that failed of its own is reported with its
// error, as before.
func TestWaitFlushesReportsAFlushItsContextStopped(t *testing.T) {
	t.Parallel()
	report := func(ctx, parent context.Context, results ...flushResult) []string {
		ch := make(chan flushResult, len(results))
		for _, r := range results {
			ch <- r
		}
		var lines []string
		waitFlushes(ctx, parent, time.Second, ch, len(results), func(l string) { lines = append(lines, l) }, "s1", "the stream stays open")
		return lines
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	timedOut, stop := context.WithTimeout(t.Context(), 0)
	defer stop()
	<-timedOut.Done()
	for range 200 { // the select picks either ready case at random
		if lines := report(cancelled, cancelled, flushResult{"s1", context.Canceled}); len(lines) != 1 || !strings.HasPrefix(lines[0], "Stopped sending") {
			t.Fatalf("stopped by the caller: reported %q", lines)
		}
		if lines := report(timedOut, t.Context(), flushResult{"s1", context.DeadlineExceeded}); len(lines) != 1 || !strings.HasPrefix(lines[0], "Gave up sending") {
			t.Fatalf("stopped by the timeout: reported %q", lines)
		}
	}
	lines := report(t.Context(), t.Context(), flushResult{"s1", errors.New("boom")}, flushResult{"s2", nil})
	if len(lines) != 1 || lines[0] != "s1: its last events were not all sent: boom" {
		t.Errorf("a send error: reported %q", lines)
	}
}
