package console

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The page's commands against a host that runs as RunHost runs it: its
// loop, call queue, agent writer, heartbeat and poller each on their own
// goroutine, in a synctest bubble, so synctest.Wait is the point where
// every one of them is blocked: what was posted was handled, what was
// spawned ran as far as it can. The bubble's end fails the test if any
// goroutine is left.

// Who ends a session, in the tests of the end, and the modes where Claude
// asks only before what its rules don't allow.
const (
	byTerminal      = "terminal"
	byPage          = "page"
	bySignal        = "signal"
	byExit          = "exit" // Claude's own exit
	testAcceptEdits = "acceptEdits"
	testAuto        = "auto"
	testR1TurnEnd   = "resolve r1 turn_end " // r1 expired with its turn
)

// liveAPI is fakeAPI with the poll the test scripts.
type liveAPI struct {
	*fakeAPI

	poll func(ctx context.Context, after int64, hasAfter bool) (livestream.HostCommands, error)
}

func (a *liveAPI) PollCommands(ctx context.Context, _, _ string, after int64, hasAfter bool, _ time.Duration) (livestream.HostCommands, error) {
	return a.poll(ctx, after, hasAfter)
}

// gatedDriver counts what reaches the agent; End waits for endGate.
type gatedDriver struct {
	*fakeDriver

	endGate                   chan struct{}
	ends, answers, interrupts atomic.Int32
}

func (d *gatedDriver) End(ctx context.Context) error {
	d.ends.Add(1)
	<-d.endGate
	return d.fakeDriver.End(ctx)
}

func (d *gatedDriver) Answer(Answer) error { d.answers.Add(1); return nil }

func (d *gatedDriver) Interrupt() error { d.interrupts.Add(1); return nil }

type liveHost struct {
	h     *host
	api   *liveAPI
	drv   *gatedDriver
	exit  chan int
	mu    sync.Mutex
	log   []string
	mark  int64
	stopQ context.CancelFunc
}

// startLive starts a registered host in the bubble, its poll answered by
// poll. Call it inside synctest.Test.
func startLive(t *testing.T, poll func(ctx context.Context, after int64, hasAfter bool) (livestream.HostCommands, error)) *liveHost {
	t.Helper()
	l := &liveHost{api: &liveAPI{fakeAPI: &fakeAPI{err: map[string]error{}}, poll: poll},
		drv: &gatedDriver{fakeDriver: newFakeDriver(), endGate: make(chan struct{})}, exit: make(chan int, 1)}
	l.h = newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: l.drv, API: l.api, Clock: newFakeClock(),
		Delay: func(int, time.Duration) time.Duration { return time.Second }, Registered: true,
		Log: func(s string) { l.mu.Lock(); l.log = append(l.log, s); l.mu.Unlock() }})
	_, l.mark, _ = l.h.msgs.read(fresh, nil)
	queueCtx, stopQ := context.WithCancel(context.Background())
	l.stopQ = stopQ
	l.h.start(queueCtx)
	go func() { l.exit <- l.h.run() }()
	t.Cleanup(func() { // a failed test leaves nothing running in the bubble
		l.openGate()
		l.h.cancel()
		stopQ()
	})
	return l
}

func (l *liveHost) openGate() {
	select {
	case <-l.drv.endGate:
	default:
		close(l.drv.endGate)
	}
}

// finish lets the agent end, waits for the loop's return and the last
// calls, and stops the queue: nothing of the host is left running.
func (l *liveHost) finish(t *testing.T) int {
	t.Helper()
	l.openGate()
	code := <-l.exit
	if !l.h.calls.drain(time.Minute) {
		t.Error("the last calls didn't go out")
	}
	l.stopQ()
	return code
}

// shown is what a terminal attached from the start was shown since the
// last call (the loop's messages; read after synctest.Wait).
func (l *liveHost) shown() []string {
	m := l.h.msgs
	m.mu.Lock()
	none := l.mark >= m.next-1 && !m.closed
	m.mu.Unlock()
	if none {
		return nil // read would wait for the next
	}
	out, mark, _ := m.read(l.mark, nil)
	l.mark = mark
	var s []string
	for _, m := range out {
		if m.Line != nil {
			s = append(s, m.Line.Kind+": "+m.Line.Text)
		}
	}
	return s
}

func (l *liveHost) logged(sub string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.log, func(s string) bool { return strings.Contains(s, sub) })
}

// calls is the fake API's record so far.
func (l *liveHost) calls() []string {
	l.api.mu.Lock()
	defer l.api.mu.Unlock()
	return slices.Clone(l.api.calls)
}

// parkAfterFirst is a poll whose first answer (a 200 with one command, so
// no early pause) turns control on, and whose next polls park until
// canceled.
func parkAfterFirst(first livestream.HostCommand) func(context.Context, int64, bool) (livestream.HostCommands, error) {
	var n atomic.Int32
	return func(ctx context.Context, _ int64, _ bool) (livestream.HostCommands, error) {
		if n.Add(1) == 1 {
			return livestream.HostCommands{Cursor: first.Seq, Commands: []livestream.HostCommand{first}}, nil
		}
		<-ctx.Done()
		return livestream.HostCommands{}, ctx.Err()
	}
}

// noop is a page command that changes nothing: a Stop of no turn.
var noop = livestream.HostCommand{Seq: 1, Kind: livestream.CommandStop, Body: []byte(`{"turn_id":"none"}`)}

// A terminal's answer and the page's, sent at once in acceptEdits or
// auto, reach Claude once: whichever the loop takes first wins, the other
// answers nothing and is told (the terminal by a notice, the page's in
// the status log), and the request is resolved on entire-api once. Run
// many times, both orders come up.
func TestHostAnswerRaceResolvesOnce(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{testAcceptEdits, testAuto} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				l := startLive(t, parkAfterFirst(noop))
				l.h.post(evReport{Report{Kind: ReportTurnStart, PermissionMode: mode}})
				l.h.post(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "rm -r build"}}})
				synctest.Wait()
				if !l.h.control().On {
					t.Fatalf("control off in %s", mode)
				}
				var wg sync.WaitGroup
				wg.Go(func() { l.h.post(evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: false}}) })
				wg.Go(func() {
					l.h.post(evCommands{1, true, livestream.HostCommands{Cursor: 2, Commands: []livestream.HostCommand{
						cmd(2, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`)}}})
				})
				wg.Wait()
				synctest.Wait()
				if n := l.drv.answers.Load(); n != 1 {
					t.Fatalf("%d answers reached Claude, want 1", n)
				}
				shown := l.shown()
				pageWon := slices.Contains(shown, "notice: "+noticeWebAnswered)
				termTold := slices.Contains(shown, "notice: "+noticeAnswered)
				pageTold := l.logged("request r1 was already answered")
				if pageWon != termTold || pageWon == pageTold {
					t.Fatalf("page won %v, terminal told %v, page's logged %v: shown %q", pageWon, termTold, pageTold, shown)
				}
				l.h.post(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
				if code := l.finish(t); code != 0 {
					t.Fatalf("exit %d", code)
				}
				var got []string
				for _, c := range l.calls() {
					if strings.HasPrefix(c, "resolve r1 ") {
						got = append(got, c)
					}
				}
				want := "resolve r1 deny terminal"
				if pageWon {
					want = "resolve r1 allow web"
				}
				check(t, "resolves", got, want)
			})
		})
	}
}

// End, by the page or a terminal, cancels a claim long-poll in flight at
// once, while Claude is still ending, and the poller is gone: an answer
// the canceled poll brought anyway (a decision for the open request) is
// never taken, and the request expires with the session. The agent's own
// exit, with no End, cancels it too (the request expires with the turn
// it died in).
func TestHostEndCancelsAPollInFlight(t *testing.T) {
	t.Parallel()
	for _, how := range []string{byTerminal, byPage, byExit} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				inFlight, canceled := make(chan struct{}), make(chan struct{})
				var n atomic.Int32
				l := startLive(t, func(ctx context.Context, _ int64, _ bool) (livestream.HostCommands, error) {
					if n.Add(1) == 1 {
						return livestream.HostCommands{Cursor: 1, Commands: []livestream.HostCommand{noop}}, nil
					}
					close(inFlight)
					<-ctx.Done()
					close(canceled)
					// The server's answer raced the cancel: it came anyway.
					return livestream.HostCommands{Cursor: 2, Commands: []livestream.HostCommand{
						cmd(2, livestream.CommandDecision, `{"request_id":"r1","decision":"allow"}`)}}, nil
				})
				l.h.post(evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
				l.h.post(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
				<-inFlight
				switch how {
				case byTerminal:
					l.h.post(evInput{wireMsg{Type: msgPrompt, Text: testExit}})
				case byPage:
					l.h.post(evCommands{1, true, livestream.HostCommands{Cursor: 3, Commands: []livestream.HostCommand{
						cmd(3, livestream.CommandEnd, `{}`)}}})
				case byExit:
					l.openGate()
					_ = l.drv.fakeDriver.End(t.Context()) //nolint:errcheck // the fake's: never fails
				}
				synctest.Wait()
				select {
				case <-canceled:
				default:
					t.Fatal("the poll in flight wasn't canceled")
				}
				if how != byExit {
					if n := l.drv.ends.Load(); n != 1 {
						t.Fatalf("%d Ends, want Claude ending once", n)
					}
					select {
					case <-l.drv.Done():
						t.Fatal("Claude already exited: the poll must be canceled while it ends")
					default:
					}
				}
				if n := l.drv.answers.Load(); n != 0 {
					t.Fatalf("%d answers reached Claude after the end", n)
				}
				l.finish(t)
				var got []string
				for _, c := range l.calls() {
					if strings.HasPrefix(c, "resolve r1 ") {
						got = append(got, c)
					}
				}
				want := "resolve r1 session_end " // the session ended with it open
				if how == byExit {
					want = testR1TurnEnd // Claude died mid-turn
				}
				check(t, "r1's resolves", got, want)
				if polls := n.Load(); polls != 2 {
					t.Fatalf("%d polls, want none after the end", polls)
				}
			})
		})
	}
}

// The page's End, a terminal's /exit and a signal, in every order and at
// once, end the session once: Claude is ended once, the page's End said
// at most once, the state reported ended once, and the command exits 0.
func TestHostPageEndRacingTerminalEnd(t *testing.T) {
	t.Parallel()
	ends := map[string]any{
		byPage:     evCommands{1, true, livestream.HostCommands{Cursor: 2, Commands: []livestream.HostCommand{cmd(2, livestream.CommandEnd, `{}`)}}},
		byTerminal: evInput{wireMsg{Type: msgPrompt, Text: testExit}},
		bySignal:   evEnd{"terminated"},
	}
	orders := [][]string{
		{byPage, byTerminal, bySignal}, {byPage, bySignal, byTerminal}, {byTerminal, byPage, bySignal},
		{byTerminal, bySignal, byPage}, {bySignal, byPage, byTerminal}, {bySignal, byTerminal, byPage},
		nil, // all at once
	}
	for _, order := range orders {
		name := strings.Join(order, ",")
		if order == nil {
			name = "at once"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				l := startLive(t, parkAfterFirst(noop))
				l.h.post(evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
				synctest.Wait()
				if order == nil {
					var wg sync.WaitGroup
					for _, e := range ends {
						wg.Go(func() { l.h.post(e) })
					}
					wg.Wait()
				}
				for _, k := range order {
					l.h.post(ends[k])
				}
				synctest.Wait()
				if n := l.drv.ends.Load(); n != 1 {
					t.Fatalf("Claude ended %d times, want once", n)
				}
				if code := l.finish(t); code != 0 {
					t.Fatalf("exit %d", code)
				}
				if n := count(l.shown(), "notice: "+noticeWebEnd); n > 1 {
					t.Fatalf("the page's End said %d times", n)
				}
				ended := 0
				for _, c := range l.calls() {
					if strings.HasPrefix(c, "state "+phaseEnded+" ") {
						ended++
					}
				}
				if ended != 1 {
					t.Fatalf("the end reported %d times: %q", ended, l.calls())
				}
			})
		})
	}
}
