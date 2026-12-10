//go:build linux || darwin

package console

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"
)

// Claude crashing mid-turn, a terminal attached on the socket and a
// request open: the host reports the crash (the request expired, the turn
// failed, claude_exited) to entire-api and the terminal, which gets the
// failure, then the end with Claude's status, then its connection closed;
// the loop returns that status without ending Claude itself, and none of
// the host's goroutines is left.
func TestHostCrashMidTurnTellsItsTerminal(t *testing.T) { //nolint:paralleltest // sets the per-user folder
	shortRunDir(t)
	ln, socket, release, err := listen(t.Context(), testSession)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer ln.Close()
	api, drv := &fakeAPI{err: map[string]error{}}, newFakeDriver()
	h := newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: drv, API: api, Clock: newFakeClock(),
		Delay: func(int, time.Duration) time.Duration { return time.Second }, Registered: true})
	queueCtx, stopQueue := context.WithCancel(context.WithoutCancel(t.Context()))
	defer stopQueue()
	h.start(queueCtx)
	exit := make(chan int, 1)
	go func() { exit <- h.run() }()
	served := make(chan struct{})
	go func() { h.serve(ln); close(served) }()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	msgs := make(chan wireMsg, 256)
	go func() {
		defer close(msgs)
		dec := json.NewDecoder(conn)
		for {
			var m wireMsg
			if dec.Decode(&m) != nil {
				return // the host closed the connection
			}
			msgs <- m
		}
	}()
	if m := receive(t, "terminal's state", msgs); m.Type != msgState {
		t.Fatalf("first message %+v, want the state", m)
	}
	h.onReport(Report{Kind: ReportTurnStart})
	h.onReport(Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}})
	for m := receive(t, "permission", msgs); m.Permission == nil; {
		m = receive(t, "permission", msgs)
	}

	drv.mu.Lock()
	drv.exit = Exit{Code: 137, LastLine: "Killed"}
	drv.mu.Unlock()
	close(drv.done) // Claude died by itself

	var seen []string
	var last wireMsg
	for timeout := time.After(hungWait); ; {
		var m wireMsg
		var open bool
		select {
		case m, open = <-msgs:
		case <-timeout:
			t.Fatalf("the terminal still attached %s after the crash; it saw %q", hungWait, seen)
		}
		if !open {
			break
		}
		switch {
		case m.Permission != nil:
			seen = append(seen, "permission "+m.Permission.RequestID+" "+m.Permission.Outcome)
		case m.Line != nil && m.Line.Kind == lineFailure:
			seen = append(seen, "failure "+m.Line.Text)
		}
		last = m
	}
	if got := strings.Join(seen, "\n"); got != "permission r1 expired\nfailure Claude exited: Killed" {
		t.Fatalf("the terminal saw:\n%s", got)
	}
	if last.Type != msgEnded || last.Code != 137 {
		t.Fatalf("the terminal's last message %+v, want ended with 137", last)
	}
	if code := receive(t, "end of the loop", exit); code != 137 {
		t.Fatalf("exit %d", code)
	}
	if drv.wasEnded() {
		t.Fatal("the host ended a Claude that had exited")
	}

	_ = ln.Close() // RunHost's
	receive(t, "end of serve", served)
	if !h.calls.drain(time.Minute) { // entire-api answers at once: no clock wait
		t.Fatal("the last calls did not go out")
	}
	stopQueue()
	awaitGoroutines(t, &h.wg)
	api.mu.Lock()
	sent := strings.Join(api.calls, "\n")
	api.mu.Unlock()
	for _, want := range []string{"resolve r1 turn_end ", `turn.end {"reason":"failed"}`, `failure {"kind":"claude_exited"`} {
		if !strings.Contains(sent, want) {
			t.Fatalf("to entire-api, no %s:\n%s", want, sent)
		}
	}
	if !strings.HasSuffix(sent, "state ended - mode= terminals=1") {
		t.Fatalf("to entire-api, not ending with the ended state:\n%s", sent)
	}
}
