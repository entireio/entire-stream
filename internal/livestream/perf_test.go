package livestream_test

// Performance tests (work budgets): what streaming a fixed input costs,
// counted (POSTs, state file writes), not timed, so the bounds hold on any
// machine and change only when the design does. A bound is derived from the
// client's limits, which these tests restate (they are unexported). Nothing
// in them depends on how fast the machine is: the flush delay and the save
// interval are an hour, so a POST or a state write happens only because the
// buffer filled, the test flushed, or the stream stopped, never because
// time passed.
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
// tool outputs), each burst flushed: each event is stored once, in order;
// every POST but the last of a flush is a full one (500 events or 1 MiB),
// and the state file is written for the new stream and at Stop only, the
// acks between coalesced into Stop's write.
//
// It fails when an event is lost, stored twice or out of order (a resend or
// ack bug); when a POST is sent before the buffer is full and before a
// flush asks for it (batching broken: a POST per event, a lower batch or
// flush threshold); or when the state file is written for acks within the
// save interval (a write per ack again, as before the coalescing).
func TestBatchingBudget(t *testing.T) {
	const (
		bursts   = 20
		perBurst = 500
		bigEvery = 25
		bigSize  = 100 << 10
	)
	h := newHarness(t, withState(stateDir(t)), func(c *livestream.Config) { c.FlushDelay = time.Hour })
	livestream.SetSaveEvery(h.c, time.Hour)
	livestream.SetSaveBytes(h.c, 1<<40) // the interval alone (TestAckStateWritesFollowBytes)
	all := []livestream.Event{openEvent()}
	src := newFakeSource(all...)
	s := h.open("s1", src)
	lastOfFlush := map[int]bool{} // index of each flush's last POST
	for b := range bursts {
		var burst []livestream.Event
		for i := range perBurst {
			n := b*perBurst + i + 1
			e := recordEvent(n)
			if n%bigEvery == 0 {
				e = bigEvent(n, bigSize)
			}
			burst = append(burst, e)
		}
		all = append(all, burst...)
		src.add(burst...) // a burst is written at once, as an agent's turn
		if err := s.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		lastOfFlush[len(h.fs.postsOfS1())-1] = true
	}
	s.Stop() // writes the last ack's state
	checkStored(t, h.fs, "s1", all)

	posts := h.fs.postsOfS1()
	for i, p := range posts {
		if !lastOfFlush[i] && p.events < batchEvents && p.bytes < flushBytes {
			t.Errorf("POST %d of %d: %d events in %d bytes before its flush, want %d events or %d bytes (the batch limits)",
				i+1, len(posts), p.events, p.bytes, batchEvents, flushBytes)
		}
	}
	// The new stream's write and Stop's: every ack came within the save
	// interval of the first write.
	const wantWrites = 2
	writes := livestream.StateWrites(h.c)
	if writes != wantWrites {
		t.Errorf("%d state writes, want %d (the new stream's, then the last ack's at Stop)", writes, wantWrites)
	}
	t.Logf("%d events (%d of 100 KB) in %d flushed bursts: %d POSTs, %d state writes (want %d)",
		len(all), (len(all)-1)/bigEvery, bursts, len(posts), writes, wantWrites)
}
