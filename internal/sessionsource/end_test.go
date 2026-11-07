package sessionsource

import (
	"context"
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
