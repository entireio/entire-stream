package livestream_test

// Performance tests (work budgets): what streaming a fixed input costs,
// counted (POSTs, state file writes), not timed, so the bounds hold on any
// machine and change only when the design does. A bound is derived from the
// client's limits, which these tests restate (they are unexported).
//
// How to read them: each logs its measured counts beside its bounds (mise
// run test:perf). A failure means a change does more work for the same input
// than the design allows, never that a run was slow. A change of design that
// moves a bound updates it in the same commit, saying why.

import (
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	batchEvents = 500     // livestream's maxBatchEvents: events per POST
	flushBytes  = 1 << 20 // livestream's flushBytes: buffered bytes sent at once
)

// 10,000 events in 20 bursts, one in 25 of them 100 KB (as an agent's large
// tool outputs): each is stored once, in order; the POSTs are those the
// batch limits call for, and the state file is written per interval, not
// per ack.
//
// It fails when an event is lost, stored twice or out of order (a resend or
// ack bug); when there are more POSTs than the limits call for (batching
// broken: a POST per event, a lower flush threshold, FlushDelay ignored);
// or when the state file is written more than once per save interval (a
// write per ack again, as before the coalescing).
func TestBatchingBudget(t *testing.T) {
	const (
		bursts    = 20
		perBurst  = 500
		bigEvery  = 25
		bigSize   = 100 << 10
		saveEvery = 100 * time.Millisecond
	)
	h := newHarness(t, withState(stateDir(t)), func(c *livestream.Config) { c.FlushDelay = 20 * time.Millisecond })
	livestream.SetSaveEvery(h.c, saveEvery)
	all := []livestream.Event{openEvent()}
	src := newFakeSource(all...)
	start := time.Now()
	s := h.open("s1", src)
	burstBytes := 0
	for b := range bursts {
		var burst []livestream.Event
		burstBytes = 0
		for i := range perBurst {
			n := b*perBurst + i + 1
			e := recordEvent(n)
			if n%bigEvery == 0 {
				e = bigEvent(n, bigSize)
			}
			burstBytes += len(e.Body)
			burst = append(burst, e)
		}
		all = append(all, burst...)
		src.add(burst...) // a burst is written at once, as an agent's turn
		storedAtLeast(t, h.fs, "s1", len(all))
	}
	s.Stop() // writes the last ack's state
	elapsed := time.Since(start)
	checkStored(t, h.fs, "s1", all)

	// Per burst: a POST per 500 events, one per 1 MiB buffered (the client
	// sends at once when that much waits), and one for the rest.
	maxPosts := bursts * (perBurst/batchEvents + burstBytes/flushBytes + 2)
	posts := len(h.fs.postsOfS1())
	if posts > maxPosts {
		t.Errorf("%d POSTs for %d events in %d bursts, want at most %d (the batch limits)", posts, len(all), bursts, maxPosts)
	}
	// The new stream's write, one per interval of acks, and Stop's.
	maxWrites := 1 + int(elapsed/saveEvery) + 1 + 1
	writes := livestream.StateWrites(h.c)
	if writes > maxWrites {
		t.Errorf("%d state writes in %v, want at most %d (one per %v of acks)", writes, elapsed.Round(time.Millisecond), maxWrites, saveEvery)
	}
	t.Logf("%d events (%d of 100 KB) in %d bursts: %d POSTs (bound %d), %d state writes in %v (bound %d)",
		len(all), (len(all)-1)/bigEvery, bursts, posts, maxPosts, writes, elapsed.Round(time.Millisecond), maxWrites)
}
