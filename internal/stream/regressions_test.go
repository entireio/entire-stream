package stream

// Regression tests for implementation review v1 (docs/reviews/
// session-streaming-review-v1.md), converted from its reproducers.

import (
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// SS-003: concurrent starts of the same session leave exactly one owner,
// whose socket stays reachable after the loser gives up.
func TestConcurrentStartsHaveExactlyOneOwner(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	ref := Ref{Provider: "claude", ID: "s1"}
	path, _ := socketPath(ref)
	for attempt := range 200 {
		const n = 4
		gate := make(chan struct{})
		var wg sync.WaitGroup
		owners := make(chan *control, n)
		for range n {
			wg.Go(func() {
				<-gate
				if c, err := listenControl(ref); err == nil {
					owners <- c
				} else if !strings.Contains(err.Error(), "already being streamed") {
					t.Errorf("attempt %d: unexpected error %v", attempt, err)
				}
			})
		}
		close(gate)
		wg.Wait()
		close(owners)
		var got []*control
		for c := range owners {
			got = append(got, c)
		}
		if len(got) != 1 {
			for _, c := range got {
				c.close()
			}
			t.Fatalf("attempt %d: %d owners, want exactly 1", attempt+1, len(got))
		}
		if _, err := ask(path, controlRequest{Op: "ping"}, time.Second); err != nil {
			t.Fatalf("attempt %d: the owner's socket is gone after the losers exited: %v", attempt+1, err)
		}
		if attempt%50 == 0 { // stop reaches the surviving owner
			if err := Stop(ref); err != nil {
				t.Fatal(err)
			}
			select {
			case <-got[0].stop:
			case <-time.After(time.Second):
				t.Fatal("stop did not reach the owner")
			}
		}
		got[0].close()
	}
}

// SS-003: an entry whose owner is gone is reclaimed; a live owner's is not
// removed by a failed stop.
func TestStaleEntryRecoveryKeepsLiveOwners(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	ref := Ref{Provider: "codex", ID: "t1"}
	path, _ := socketPath(ref)
	// A crashed owner: socket file left behind, lock not held.
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Stop(ref); err == nil || !strings.Contains(err.Error(), "no running stream") {
		t.Fatalf("stale stop: %v", err)
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("stale socket not cleaned up")
	}
	_ = os.WriteFile(path, nil, 0o600)
	c, err := listenControl(ref)
	if err != nil {
		t.Fatalf("stale entry not reclaimed: %v", err)
	}
	defer c.close()
	// A live owner that does not answer (e.g. busy) keeps its socket.
	_ = c.ln.Close()
	if err := Stop(ref); err == nil || strings.Contains(err.Error(), "no running stream") {
		t.Fatalf("stop of an unresponsive live owner: %v", err)
	}
	if _, err := listenControl(ref); err == nil {
		t.Fatal("a second owner was admitted while the first holds the lock")
	}
}
