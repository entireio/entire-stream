package agentrun

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// An agent that can't start returns only once its session is no longer
// followed: the caller closes the client and writes the summary next.
func TestLaunchStopsFollowingWhenTheAgentCannotStart(t *testing.T) {
	t.Parallel()
	var following atomic.Bool
	err := Launch(t.Context(), LaunchConfig{
		Bin:     filepath.Join(t.TempDir(), "no-such-agent"),
		Dir:     t.TempDir(),
		In:      strings.NewReader(""),
		Out:     io.Discard,
		Errout:  io.Discard,
		Program: "claude",
		Status:  NewStatus(io.Discard, "Claude", "claude", ""),
		Follow: func(ctx context.Context, _ <-chan struct{}) error {
			following.Store(true)
			defer following.Store(false)
			select {
			case <-ctx.Done():
				time.Sleep(50 * time.Millisecond) // a slow stop
			case <-time.After(10 * time.Second):
			}
			return nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "start claude") {
		t.Fatalf("err = %v, want the start's", err)
	}
	if following.Load() {
		t.Fatal("Launch returned while the session was still followed")
	}
}
