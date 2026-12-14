package livestream_test

import (
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// panicSource panics in Next once it has returned n events, as an agent's
// parser might on a transcript line it doesn't expect.
type panicSource struct {
	*fakeSource

	n, taken int
}

func (p *panicSource) Next() (livestream.Event, bool, error) {
	e, ok, err := p.fakeSource.Next()
	if ok {
		if p.taken == p.n {
			panic("boom")
		}
		p.taken++
	}
	return e, ok, err
}

// A panic in the source stops its stream, not the process: the stream ends
// with the panic as its error, the stack is reported, and the next run
// resumes from the last ack, every event stored once.
func TestAPanicInTheSourceStopsOnlyItsStream(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	all := session(6, true)
	src := &panicSource{fakeSource: newFakeSource(all[:4]...), n: 4}
	s := h.open("s1", src)
	storedAtLeast(t, h.fs, "s1", 4)
	src.add(all[4:]...)

	if err := waitDone(t, s); err == nil || err.Error() != "panic: boom" {
		t.Fatalf("stream ended with %v, want panic: boom", err)
	}
	if !h.reported("live stream s1 stopped: panic: boom") {
		t.Errorf("reports %q, want the stream stopped by the panic", h.reports)
	}
	if !h.reported("panic_test.go") {
		t.Errorf("reports %q, want the panic's stack", h.reports)
	}
	if got := readState(t, dir)["s1"]; got.Closed || got.LastAck != 4 {
		t.Errorf("saved %+v, want open at ack 4", got)
	}

	h.restart()
	finish(t, h.open("s1", newFakeSource(all...)))
	checkStored(t, h.fs, "s1", all)
}
