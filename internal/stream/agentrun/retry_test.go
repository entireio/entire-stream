package agentrun

import (
	"context"
	"testing"
	"time"
)

// This sets the tests' retry policy, before any test runs:
// short, still growing.
var _ = func() bool {
	retryFirst, retryMax = time.Millisecond, 200*time.Millisecond
	return true
}()

// The waits double from retryFirst up to retryMax, start over on reset,
// and stop when the context ends.
func TestBackoff(t *testing.T) {
	t.Parallel()
	var b backoff
	var got []time.Duration
	for range 10 {
		if !b.wait(t.Context()) {
			t.Fatal("wait ended early")
		}
		got = append(got, b.last)
	}
	if got[0] != retryFirst || got[1] != 2*retryFirst || got[9] != retryMax {
		t.Fatalf("waits %v", got)
	}
	b.reset()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if b.wait(ctx) || b.last != retryFirst {
		t.Fatalf("after reset and cancel: wait %v", b.last)
	}
}
