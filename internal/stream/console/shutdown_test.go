package console

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The host's shutdown and failure paths, with its goroutines running.

// hungAPI is an entire-api that never answers: each call says it started
// (its kind on started) and returns only once its context ended (its kind
// on returned). A call that starts once over is set counts as late.
type hungAPI struct {
	started  chan string
	returned chan string
	over     atomic.Bool
	late     atomic.Int32
}

func newHungAPI() *hungAPI {
	return &hungAPI{started: make(chan string, 64), returned: make(chan string, 64)}
}

func (a *hungAPI) hang(ctx context.Context, kind string) error {
	if a.over.Load() {
		a.late.Add(1)
	}
	a.started <- kind
	<-ctx.Done()
	a.returned <- kind
	return ctx.Err()
}

func (a *hungAPI) RegisterHost(ctx context.Context, _ string, _ livestream.HostRegister) (livestream.HostRegistration, error) {
	return livestream.HostRegistration{}, a.hang(ctx, testRegister)
}

func (a *hungAPI) Heartbeat(ctx context.Context, _, _ string) error {
	return a.hang(ctx, callHeartbeat)
}

func (a *hungAPI) PostHostState(ctx context.Context, _ string, _ livestream.HostState) error {
	return a.hang(ctx, "state")
}

func (a *hungAPI) PostHostEvents(ctx context.Context, _, _ string, _ []livestream.HostEvent) ([]int64, error) {
	return nil, a.hang(ctx, "events")
}

func (a *hungAPI) OpenPermission(ctx context.Context, _, _, _ string, _ livestream.PermissionOpen) (string, error) {
	return "", a.hang(ctx, "open")
}

func (a *hungAPI) ResolvePermission(ctx context.Context, _, _, _ string, _ livestream.PermissionResolve) (string, error) {
	return "", a.hang(ctx, "resolve")
}

// PollCommands parks until its context ends, unrecorded: the poller's
// call, which the host's end cancels (TestHostEndCancelsAPollInFlight).
func (a *hungAPI) PollCommands(ctx context.Context, _, _ string, _ int64, _ bool, _ time.Duration) (livestream.HostCommands, error) {
	<-ctx.Done()
	return livestream.HostCommands{}, ctx.Err()
}

// wasEnded reports whether the host called End.
func (d *fakeDriver) wasEnded() bool { d.mu.Lock(); defer d.mu.Unlock(); return d.ended }

// callHeartbeat is the heartbeat's kind among hungAPI's calls.
const callHeartbeat = "heartbeat"

// hungWait bounds the tests' waits: a hung test, not a timing.
const hungWait = 10 * time.Second

// receive is the next value on ch, failing the test if none comes.
func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(hungWait):
		t.Fatalf("no %s in %s", what, hungWait)
		var zero T
		return zero
	}
}

// awaitGoroutines waits for every goroutine the host started to end.
func awaitGoroutines(t *testing.T, wg *sync.WaitGroup) {
	t.Helper()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	receive(t, "end of the host's goroutines", done)
}

// /exit while entire-api hangs on the queue's call and on a heartbeat: the
// loop ends anyway and Claude is ended; the heartbeat's call is cancelled
// with the loop, the queue's call gets the end's bounded drain (on the
// clock) and is cancelled with the queue, and no call waiting starts after
// that; none of the host's goroutines is left.
func TestHostEndsWithCallsInFlight(t *testing.T) {
	t.Parallel()
	api, drv, clock := newHungAPI(), newFakeDriver(), newFakeClock()
	h := newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: drv, API: api, Clock: clock,
		Delay: func(int, time.Duration) time.Duration { return time.Second }, Registered: true})
	queueCtx, stopQueue := context.WithCancel(context.WithoutCancel(t.Context()))
	defer stopQueue()
	h.start(queueCtx)
	exit := make(chan int, 1)
	go func() { exit <- h.run() }()

	h.onReport(Report{Kind: ReportTurnStart}) // turn.start, then the state, wait in the queue
	h.onReport(Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}})
	if k := receive(t, "queued call", api.started); k != "events" {
		t.Fatalf("the queue's first call is %s, want turn.start's events", k)
	}
	clock.WaitForWaiters(t, 1) // the heartbeat's wait
	clock.Advance(heartbeatEvery)
	if k := receive(t, callHeartbeat, api.started); k != callHeartbeat {
		t.Fatalf("started %s, want the heartbeat", k)
	}

	h.post(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	if code := receive(t, "end of the loop", exit); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if !drv.wasEnded() {
		t.Fatal("Claude was not ended")
	}
	if k := receive(t, "cancelled call", api.returned); k != callHeartbeat {
		t.Fatalf("%s returned first, want the heartbeat's, cancelled with the loop", k)
	}

	drained := make(chan bool, 1)
	go func() { drained <- h.calls.drain(drainBound) }()
	clock.WaitForWaiters(t, 1)
	clock.Advance(drainBound)
	if receive(t, "drain", drained) {
		t.Fatal("drained, with entire-api hanging")
	}
	api.over.Store(true)
	stopQueue() // RunHost's return
	if k := receive(t, "cancelled call", api.returned); k != "events" {
		t.Fatalf("%s returned, want the queue's call in flight", k)
	}
	awaitGoroutines(t, &h.wg)
	if n := api.late.Load(); n != 0 {
		t.Fatalf("%d calls started after the queue ended", n)
	}
}

// /exit with a permission request open, Claude gone before it reported the
// turn's end: the request expires as session_end, on entire-api and on the
// terminals; the turn ends interrupted; Claude gets no answer.
func TestHostEndExpiresAnOpenRequest(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.do(evTerminals{1}, evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
	r.send(t)
	r.shown()
	r.do(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
	<-r.drv.Done() // End ran
	r.do(evExited{})
	if !r.h.finished || r.h.exitCode != 0 {
		t.Fatalf("finished %v, exit %d", r.h.finished, r.h.exitCode)
	}
	check(t, "to entire-api", r.send(t),
		"resolve r1 session_end ",
		`turn.end {"reason":"interrupted"}`,
		"state ended - mode= terminals=1")
	check(t, "shown", r.shown(),
		`permission r1 `+testTool+` "ls" expired`,
		"notice: (interrupted)",
		"status ended  ")
	if ops := r.ops(); len(ops) != 0 {
		t.Fatalf("to the agent: %q", ops)
	}
	if _, _, ok := r.h.msgs.read(r.mark, nil); ok || r.h.msgs.lastMsg().Type != msgEnded {
		t.Fatalf("the terminals didn't hear the end: %+v", r.h.msgs.lastMsg())
	}
}
