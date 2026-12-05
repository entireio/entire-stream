package console

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// beatRig runs a heartbeat on a fake clock whose beats answer from a
// script (nil once it runs out), recording the beats' times and what the
// heartbeat told.
type beatRig struct {
	clock   *fakeClock
	mu      sync.Mutex
	answers []error
	beats   []time.Duration // since the start
	told    []string
	done    chan struct{}
}

func runBeat(t *testing.T, answers ...error) *beatRig {
	t.Helper()
	r := &beatRig{clock: newFakeClock(), answers: answers, done: make(chan struct{})}
	start := r.clock.Now()
	b := &heartbeat{clock: r.clock,
		beat: func(context.Context) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.beats = append(r.beats, r.clock.Now().Sub(start))
			if len(r.answers) == 0 {
				return nil
			}
			err := r.answers[0]
			r.answers = r.answers[1:]
			return err
		},
		offline: func(down bool) { r.tell(fmt.Sprintf("offline %v", down)) },
		revived: func() { r.tell("revived") },
		refused: func(err error) { r.tell("refused: " + err.Error()) },
	}
	ctx, cancel := context.WithCancel(t.Context())
	go func() { b.run(ctx); close(r.done) }()
	t.Cleanup(func() { cancel(); <-r.done })
	return r
}

func (r *beatRig) tell(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.told = append(r.told, s)
}

// step lets one beat go out: it waits for the heartbeat to wait, then
// moves the clock a period on.
func (r *beatRig) step(t *testing.T) {
	t.Helper()
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(heartbeatEvery)
}

func (r *beatRig) got() (beats, told string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprint(r.beats), fmt.Sprint(r.told)
}

var errNet = errors.New("send request: connection refused")

// Beats go out every 15 s; 45 s without one getting through is offline,
// told once, and the next that does is online again.
func TestHeartbeatOfflineAndBack(t *testing.T) {
	t.Parallel()
	r := runBeat(t, nil, errNet, errNet, errNet, errNet, nil)
	for range 6 {
		r.step(t)
	}
	r.clock.WaitForWaiters(t, 1) // the sixth beat was handled
	beats, told := r.got()
	if beats != "[15s 30s 45s 1m0s 1m15s 1m30s]" || told != "[offline true offline false]" {
		t.Fatalf("beats %s, told %s", beats, told)
	}
}

// A refusal for good (another host took over) stops the heartbeat.
func TestHeartbeatStopsWhenRefused(t *testing.T) {
	t.Parallel()
	superseded := &livestream.HostError{StatusCode: 409, Code: livestream.CodeHostSuperseded}
	r := runBeat(t, superseded)
	r.step(t)
	<-r.done
	if _, told := r.got(); told != "[refused: "+superseded.Error()+"]" {
		t.Fatalf("told %s", told)
	}
}

// A beat that gets through after more than the server's offline bound of
// wall time without one (the machine slept: the clock jumps) tells the
// host it may have been settled offline unseen; beats on time, and the
// first after an outage the heartbeat saw (offline false), don't.
func TestHeartbeatRevivedAfterASleep(t *testing.T) {
	t.Parallel()
	r := runBeat(t)
	r.step(t)
	r.clock.WaitForWaiters(t, 1)
	r.clock.Advance(heartbeatEvery + offlineAfter) // asleep
	r.step(t)
	r.clock.WaitForWaiters(t, 1)
	beats, told := r.got()
	if beats != "[15s 1m15s 1m30s]" || told != "[revived]" {
		t.Fatalf("beats %s, told %s", beats, told)
	}
}
