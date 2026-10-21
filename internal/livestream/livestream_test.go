package livestream_test

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// streamLive opens session id on h with session.open and 3 records, then
// appends 3 more records and session.close in two steps, waiting for each
// step's acks, like a live session would. It returns the source.
func streamLive(t *testing.T, h *harness, id string) *fakeSource {
	t.Helper()
	all := session(6, true)
	src := newFakeSource(all[:4]...)
	s := h.open(id, src)
	eventually(t, "first acks", func() bool { return s.Status().Acked >= 4 })
	src.add(all[4:7]...)
	eventually(t, "second acks", func() bool { return s.Status().Acked >= 7 })
	src.add(all[7])
	if st := waitDone(t, s); st.Err != nil || st.Acked != 8 || st.Sent != 8 || st.Pending != 0 {
		t.Fatalf("final status %+v, want 8 sent and acked, nothing pending, no error", st)
	}
	checkStored(t, h.fs, id, all)
	return src
}

func TestDeliversEventsAndFinishesOnClose(t *testing.T) {
	h := newHarness(t)
	src := streamLive(t, h, "s1")
	if got := src.resetsSeen(); !slices.Equal(got, []int64{1}) {
		t.Errorf("ResetTo calls %v, want only the initial [1]", got)
	}
	checkOneInFlight(t, h)
}

// TestFaultsDeliverExactlyOnce covers the retried and resent rows of the
// response table: whatever goes wrong, the server ends with every event
// exactly once, in order.
func TestFaultsDeliverExactlyOnce(t *testing.T) {
	truncate := func(n int) func(*fakeSession) {
		return func(s *fakeSession) { s.events = s.events[:n] }
	}
	tests := []struct {
		name       string
		faults     []fault
		wantResets []int64 // ResetTo calls after the initial one
	}{
		{name: "network error before storing", faults: []fault{{drop: true}}},
		{name: "network error after storing", faults: []fault{{dropAfterStore: true}}},
		{name: "500", faults: []fault{{status: http.StatusInternalServerError, body: `{"code":"internal"}`}}},
		{name: "503 twice", faults: []fault{{status: 503, body: `oops`}, {status: 503}}},
		{name: "429", faults: []fault{{status: http.StatusTooManyRequests, body: `{"code":"rate_limited"}`}}},
		{name: "seq_gap after the server lost events", faults: []fault{{}, {before: truncate(2)}}, wantResets: []int64{3}},
		{name: "seq_gap with ack 0", faults: []fault{{}, {before: truncate(0)}}, wantResets: []int64{1}},
		{name: "lower ack on a 200", faults: []fault{{afterStore: truncate(1)}}, wantResets: []int64{2}},
		{name: "scripted seq_gap ack 0 on the first POST", faults: []fault{{status: 409, body: `{"ack":0,"code":"seq_gap"}`}}, wantResets: []int64{1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.fs.script("s1", tt.faults...)
			src := streamLive(t, h, "s1")
			want := append([]int64{1}, tt.wantResets...)
			if got := src.resetsSeen(); !slices.Equal(got, want) {
				t.Errorf("ResetTo calls %v, want %v", got, want)
			}
			checkOneInFlight(t, h)
		})
	}
}

func Test401RefreshesTokenOnce(t *testing.T) {
	h := newHarness(t)
	h.creds.token, h.creds.afterRefresh = "stale", goodToken
	streamLive(t, h, "s1")
	if tok, _ := h.creds.refreshes(); tok != 1 {
		t.Errorf("RefreshToken calls = %d, want 1", tok)
	}
}

func Test401TwiceStopsTheClient(t *testing.T) {
	h := newHarness(t)
	h.creds.token = "revoked"
	idle := h.open("idle", newFakeSource())
	s := h.open("s1", newFakeSource(session(2, false)...))
	for _, st := range []livestream.Status{waitDone(t, s), waitDone(t, idle)} {
		if !errors.Is(st.Err, livestream.ErrUnauthorized) {
			t.Errorf("stream error %v, want ErrUnauthorized", st.Err)
		}
	}
	if tok, _ := h.creds.refreshes(); tok != 1 {
		t.Errorf("RefreshToken calls = %d, want 1", tok)
	}
	if _, err := h.c.Open(t.Context(), "s2", newFakeSource()); !errors.Is(err, livestream.ErrUnauthorized) {
		t.Errorf("Open after the client failed: %v, want ErrUnauthorized", err)
	}
	if !h.reported("log in again") {
		t.Errorf("no login message reported: %q", h.reports)
	}
}

func TestWrongCellRefreshesTarget(t *testing.T) {
	h := newHarness(t)
	h.creds.repoID, h.creds.freshRepoID = "moved-repo", testRepo
	streamLive(t, h, "s1")
	if _, target := h.creds.refreshes(); target != 1 {
		t.Errorf("RefreshTarget calls = %d, want 1", target)
	}
}

func TestSessionClosedFinishes(t *testing.T) {
	h := newHarness(t)
	h.fs.script("s1", fault{status: 409, body: `{"ack":3,"code":"session_closed"}`})
	s := h.open("s1", newFakeSource(session(2, false)...))
	if st := waitDone(t, s); st.Err != nil {
		t.Fatalf("status %+v, want finished without error", st)
	}
	if err := s.Flush(t.Context()); err != nil {
		t.Errorf("Flush on a finished stream: %v", err)
	}
	if !h.reported("already closed") {
		t.Errorf("reports %q, want the closed session", h.reports)
	}
}

// TestRefusalsStopTheStream covers the terminal rows of the response table.
func TestRefusalsStopTheStream(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(*fakeServer)
		events     []livestream.Event
		wantStatus int
		wantCode   string
		wantText   string
	}{
		{
			name: "stream_superseded",
			setup: func(fs *fakeServer) {
				fs.mu.Lock()
				fs.session("s1").streamID = "7ZZZZZZZZZZZZZZZZZZZZZZZZZ" // a newer stream
				fs.mu.Unlock()
			},
			wantStatus: 409, wantCode: "stream_superseded", wantText: "another observer",
		},
		{
			name:       "session_too_large",
			setup:      scripted(fault{status: 413, body: `{"code":"session_too_large","message":"over 32 MiB"}`}),
			wantStatus: 413, wantCode: "session_too_large", wantText: "checkpoint keeps the full record",
		},
		{
			name:       "batch_too_large",
			setup:      scripted(fault{status: 413, body: `{"code":"batch_too_large"}`}),
			wantStatus: 413, wantCode: "batch_too_large",
		},
		{
			name:       "invalid_event from the real check: no session.open first",
			events:     session(2, false)[1:],
			wantStatus: 400, wantCode: "invalid_event",
		},
		{
			name:       "invalid_records",
			setup:      scripted(fault{status: 400, body: `{"code":"invalid_records","message":"bad op"}`}),
			wantStatus: 400, wantCode: "invalid_records", wantText: "bad op",
		},
		{name: "403", setup: scripted(fault{status: 403, body: `{"code":"forbidden"}`}), wantStatus: 403, wantCode: "forbidden"},
		{name: "404", setup: scripted(fault{status: 404, body: `not found`}), wantStatus: 404, wantText: "not found"},
		{name: "422", setup: scripted(fault{status: 422, body: `{"code":"invalid_stream_id"}`}), wantStatus: 422, wantCode: "invalid_stream_id"},
		{name: "unknown 409", setup: scripted(fault{status: 409, body: `{"code":"something_new"}`}), wantStatus: 409, wantCode: "something_new"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			if tt.setup != nil {
				tt.setup(h.fs)
			}
			events := tt.events
			if events == nil {
				events = session(2, false)
			}
			s := h.open("s1", newFakeSource(events...))
			st := waitDone(t, s)
			se := serverError(st.Err)
			if se == nil || se.StatusCode != tt.wantStatus || se.Code != tt.wantCode {
				t.Fatalf("stream error %v, want a %d %q refusal", st.Err, tt.wantStatus, tt.wantCode)
			}
			if !strings.Contains(se.Error(), tt.wantText) {
				t.Errorf("error %q, want it to mention %q", se.Error(), tt.wantText)
			}
			if err := s.Flush(t.Context()); serverError(err) == nil {
				t.Errorf("Flush on a refused stream: %v, want the refusal", err)
			}
			if !h.reported("stopped") {
				t.Errorf("reports %q, want the stop", h.reports)
			}
			if len(h.fs.postsOfS1()) != 1 {
				t.Errorf("POSTs = %d, want 1 (no retry after a refusal)", len(h.fs.postsOfS1()))
			}
		})
	}
}

func scripted(f fault) func(*fakeServer) {
	return func(fs *fakeServer) { fs.script("s1", f) }
}

func TestFlushTimerBatchesABurst(t *testing.T) {
	const delay = 100 * time.Millisecond
	h := newHarness(t, func(c *livestream.Config) { c.FlushDelay = delay })
	src := newFakeSource(openEvent())
	start := time.Now()
	s := h.open("s1", src)
	src.add(recordEvent(1))
	src.add(recordEvent(2))
	eventually(t, "acks", func() bool { return s.Status().Acked == 3 })
	posts := h.fs.postsOfS1()
	if len(posts) != 1 || posts[0].events != 3 {
		t.Fatalf("POSTs %+v, want one with the 3 events", posts)
	}
	if waited := posts[0].at.Sub(start); waited < delay {
		t.Errorf("first POST after %v, want at least the %v flush delay", waited, delay)
	}
}

func TestFlushByteThresholdSendsAtOnce(t *testing.T) {
	h := newHarness(t, func(c *livestream.Config) { c.FlushDelay = time.Hour })
	events := []livestream.Event{openEvent()}
	for i := range 12 {
		events = append(events, bigEvent(i, 100<<10))
	}
	s := h.open("s1", newFakeSource(events...))
	eventually(t, "a POST without the timer", func() bool { return s.Status().Acked > 0 })
	if st := s.Status(); st.Pending == 0 {
		t.Errorf("status %+v: the tail under 1 MiB should wait for the timer", st)
	}
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkStored(t, h.fs, "s1", events)
}

func TestPostsStayWithinLimits(t *testing.T) {
	h := newHarness(t, func(c *livestream.Config) { c.FlushDelay = time.Hour })
	events := session(1200, false)
	// Just under 1 MiB of small events, then one oversized event: the POST
	// is split so that the big event goes alone.
	for i := range 95 {
		events = append(events, bigEvent(i, 10<<10))
	}
	events = append(events, bigEvent(-1, 5<<19))
	src := newFakeSource(events...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkStored(t, h.fs, "s1", events)
	posts := h.fs.postsOfS1()
	if len(posts) < 4 {
		t.Errorf("%d POSTs, want the 1200 events split into at least 3 plus the big ones", len(posts))
	}
	for _, p := range posts {
		if p.events > 500 || (p.bytes > 3<<20 && p.events != 1) {
			t.Errorf("POST with %d events, %d bytes is over the limits", p.events, p.bytes)
		}
	}
	if last := posts[len(posts)-1]; last.events != 1 || last.bytes < 5<<19 {
		t.Errorf("last POST %+v, want the oversized event alone", last)
	}
	checkOneInFlight(t, h)
}

func TestStreamsProgressIndependently(t *testing.T) {
	h := newHarness(t)
	h.fs.setDown("stuck", true)
	stuck := h.open("stuck", newFakeSource(session(2, false)...))
	streamLive(t, h, "ok")
	st := stuck.Status()
	if st.Err == nil || st.Acked != 0 {
		t.Fatalf("stuck stream %+v, want it retrying", st)
	}
	select {
	case <-stuck.Done():
		t.Fatal("stuck stream ended")
	default:
	}
	h.fs.setDown("stuck", false)
	if err := stuck.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkStored(t, h.fs, "stuck", session(2, false))
}

func TestStatusReportsDelivery(t *testing.T) {
	h := newHarness(t)
	h.fs.setDown("s1", true)
	events := session(4, false)
	s := h.open("s1", newFakeSource(events...))
	eventually(t, "the error in status", func() bool { return s.Status().Err != nil })
	if st := s.Status(); st.Sent != 5 || st.Acked != 0 || st.Pending != 5 {
		t.Errorf("status while down %+v, want 5 sent, 0 acked, 5 pending", st)
	}
	if !h.reported("retrying") {
		t.Errorf("reports %q, want the retry", h.reports)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := s.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Flush while down: %v, want the deadline", err)
	}
	h.fs.setDown("s1", false)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if st := s.Status(); st != (livestream.Status{Sent: 5, Acked: 5}) {
		t.Errorf("status after recovery %+v, want 5 sent and acked, healthy", st)
	}
	if !h.reported("delivering again") {
		t.Errorf("reports %q, want the recovery", h.reports)
	}
	checkStored(t, h.fs, "s1", events)
}

func TestStopIsPromptAndLeavesNoGoroutines(t *testing.T) {
	h := newHarness(t, func(c *livestream.Config) { c.MinBackoff, c.MaxBackoff = time.Hour, time.Hour })
	before := runtime.NumGoroutine()

	idle := h.open("idle", newFakeSource())
	h.fs.script("inflight", fault{hang: true})
	inflight := h.open("inflight", newFakeSource(session(1, false)...))
	<-h.fs.hung
	h.fs.script("backoff", fault{status: 503})
	backoff := h.open("backoff", newFakeSource(session(1, false)...))
	eventually(t, "the backoff", func() bool { return backoff.Status().Err != nil })

	for name, s := range map[string]*livestream.Stream{"idle": idle, "in flight": inflight, "in backoff": backoff} {
		start := time.Now()
		s.Stop()
		if d := time.Since(start); d > time.Second {
			t.Errorf("Stop %s took %v", name, d)
		}
		if st := s.Status(); !errors.Is(st.Err, livestream.ErrStopped) {
			t.Errorf("status after Stop %s: %+v, want ErrStopped", name, st)
		}
		if err := s.Flush(t.Context()); !errors.Is(err, livestream.ErrStopped) {
			t.Errorf("Flush after Stop %s: %v, want ErrStopped", name, err)
		}
		s.Stop() // idempotent
	}
	h.hc.CloseIdleConnections()
	eventually(t, "goroutines to settle", func() bool { return runtime.NumGoroutine() <= before })

	// The stream stays open on the server, and the session can be opened
	// again.
	h.fs.mu.Lock()
	closed := h.fs.session("inflight").closed
	h.fs.mu.Unlock()
	if closed {
		t.Error("Stop closed the session on the server")
	}
	if _, err := h.c.Open(t.Context(), "idle", newFakeSource()); err != nil {
		t.Errorf("Open after Stop: %v", err)
	}
}

func TestOpenRefusesASecondStreamForASession(t *testing.T) {
	h := newHarness(t)
	h.open("s1", newFakeSource())
	if _, err := h.c.Open(t.Context(), "s1", newFakeSource()); err == nil {
		t.Error("second Open of s1 succeeded")
	}
}

// checkOneInFlight asserts no session ever had two POSTs in flight.
func checkOneInFlight(t *testing.T, h *harness) {
	t.Helper()
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.fs.maxInFlight > 1 {
		t.Errorf("%d POSTs in flight for one stream, want at most 1", h.fs.maxInFlight)
	}
}
