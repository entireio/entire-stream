package livestream_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	storedAtLeast(t, h.fs, id, 4)
	src.add(all[4:7]...)
	storedAtLeast(t, h.fs, id, 7)
	src.add(all[7])
	if err := waitDone(t, s); err != nil {
		t.Fatalf("stream ended with %v, want finished on its acked session.close", err)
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
	for _, err := range []error{waitDone(t, s), waitDone(t, idle)} {
		if !errors.Is(err, livestream.ErrUnauthorized) {
			t.Errorf("stream error %v, want ErrUnauthorized", err)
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

// A session_closed whose ack covers this run's session.close means the
// server has it: the stream is finished.
func TestSessionClosedFinishes(t *testing.T) {
	h := newHarness(t)
	h.fs.script("s1", fault{status: 409, body: `{"ack":4,"code":"session_closed"}`})
	s := h.open("s1", newFakeSource(session(2, true)...))
	if err := waitDone(t, s); err != nil {
		t.Fatalf("stream ended with %v, want finished without error", err)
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
			err := waitDone(t, s)
			se := serverError(err)
			if se == nil || se.StatusCode != tt.wantStatus || se.Code != tt.wantCode {
				t.Fatalf("stream error %v, want a %d %q refusal", err, tt.wantStatus, tt.wantCode)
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
	h.open("s1", src)
	src.add(recordEvent(1))
	src.add(recordEvent(2))
	storedAtLeast(t, h.fs, "s1", 3)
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
	storedAtLeast(t, h.fs, "s1", 1) // a POST without the timer
	time.Sleep(20 * time.Millisecond)
	if n := len(h.fs.stored("s1")); n >= len(events) {
		t.Errorf("%d of %d events stored: the tail under 1 MiB should wait for the timer", n, len(events))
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
	// The stuck stream's first refused POST may come after the other
	// stream finished: wait for its report rather than assume the order.
	eventually(t, "the stuck stream's report", func() bool { return h.reported("live stream stuck: ") })
	if n := len(h.fs.stored("stuck")); n != 0 {
		t.Fatalf("stored %d; want the stuck stream retrying", n)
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

// An outage is reported once as retrying and its end as delivering again;
// the events reach the server exactly once.
func TestOutageIsReportedAndDeliveredOnce(t *testing.T) {
	h := newHarness(t)
	h.fs.setDown("s1", true)
	events := session(4, false)
	s := h.open("s1", newFakeSource(events...))
	eventually(t, "the retry report", func() bool { return h.reported("retrying") })
	if n := len(h.fs.stored("s1")); n != 0 {
		t.Errorf("%d events stored while down", n)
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
	if !h.reported("delivering again") {
		t.Errorf("reports %q, want the recovery", h.reports)
	}
	checkStored(t, h.fs, "s1", events)
}

// A server that keeps acking less than it was sent is handled like a
// seq_gap: the events are resent at once the first time, then with backoff,
// reported, so it is never hammered (even with a Flush waiting); once it
// stores them again they are delivered exactly once.
func TestRepeatedLowAckBacksOff(t *testing.T) {
	h := newHarness(t, func(c *livestream.Config) { c.MinBackoff, c.MaxBackoff = 20*time.Millisecond, 50*time.Millisecond })
	events := session(3, true)
	ack := int64(0)
	h.fs.setLowAck("s1", &ack)
	s := h.open("s1", newFakeSource(events...))
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if err := s.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush against a low ack: %v, want the deadline", err)
	}
	if n := len(h.fs.postsOfS1()); n > 30 {
		t.Errorf("%d POSTs in 300 ms against a low ack, want backoff", n)
	}
	if !h.reported("retrying") {
		t.Errorf("reports %q, want the low ack reported", h.reports)
	}
	h.fs.setLowAck("s1", nil)
	if err := waitDone(t, s); err != nil {
		t.Fatal(err)
	}
	checkStored(t, h.fs, "s1", events)
	if !h.reported("delivering again") {
		t.Errorf("reports %q, want the recovery", h.reports)
	}
}

// One lower ack is resent at once, without waiting for a backoff.
func TestSingleLowAckResendsAtOnce(t *testing.T) {
	h := newHarness(t, func(c *livestream.Config) { c.MinBackoff, c.MaxBackoff = time.Hour, time.Hour })
	h.fs.script("s1", fault{afterStore: func(s *fakeSession) { s.events = s.events[:1] }})
	events := session(3, true)
	s := h.open("s1", newFakeSource(events...))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush after one low ack: %v", err)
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
	eventually(t, "the backoff", func() bool { return h.reported("live stream backoff: ") })

	for name, s := range map[string]*livestream.Stream{"idle": idle, "in flight": inflight, "in backoff": backoff} {
		start := time.Now()
		s.Stop()
		if d := time.Since(start); d > time.Second {
			t.Errorf("Stop %s took %v", name, d)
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

// The default client never follows a redirect: the token and the batch go
// only to the configured API URL, and the 3xx stops the stream.
func TestRedirectsAreNotFollowed(t *testing.T) {
	for _, code := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var followed atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Add(1) }))
			defer target.Close()
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL+r.URL.Path, code)
			}))
			defer api.Close()
			c := livestream.NewClient(livestream.Config{
				Credentials: &fakeCreds{token: goodToken, apiURL: api.URL, repoID: testRepo},
				FlushDelay:  time.Millisecond,
			})
			defer c.Close()
			s, err := c.Open(t.Context(), "s1", newFakeSource(session(1, false)...))
			if err != nil {
				t.Fatal(err)
			}
			err = waitDone(t, s)
			var refused *livestream.ServerError
			if !errors.As(err, &refused) || refused.StatusCode != code || !strings.Contains(err.Error(), "redirect, not followed") {
				t.Fatalf("stream ended with %v, want the %d refused", err, code)
			}
			if n := followed.Load(); n != 0 {
				t.Fatalf("the redirect target got %d requests", n)
			}
		})
	}
}

// slowSource is a fakeSource whose first ResetTo (at Open) waits for
// release, as a long transcript read again, or an open retried, would.
type slowSource struct {
	*fakeSource

	entered, release chan struct{}
	once, freed      sync.Once
}

// free lets the waiting ResetTo return; a test's cleanup frees it too, so a
// regression fails the test instead of hanging it.
func (s *slowSource) free() { s.freed.Do(func() { close(s.release) }) }

func newSlowSource(events ...livestream.Event) *slowSource {
	return &slowSource{fakeSource: newFakeSource(events...), entered: make(chan struct{}), release: make(chan struct{})}
}

func (s *slowSource) ResetTo(seq int64) error {
	s.once.Do(func() {
		close(s.entered)
		<-s.release
	})
	return s.fakeSource.ResetTo(seq)
}

// openSlow opens id with src in the background, once its ResetTo is
// reached; its result comes on the channel.
func openSlow(t *testing.T, h *harness, id string, src *slowSource) <-chan error {
	t.Helper()
	t.Cleanup(src.free) // before the harness's Close, which runs later
	done := make(chan error, 1)
	go func() {
		s, err := h.c.Open(t.Context(), id, src)
		if err == nil {
			t.Cleanup(s.Stop)
		}
		done <- err
	}()
	select {
	case <-src.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Open never reached the source's ResetTo")
	}
	return done
}

// A session slow to open (its source read again at length) holds up only
// its own Open: another session opens, a session is claimed, and a second
// Open of the slow one is refused meanwhile; then it opens and streams.
func TestASlowOpenHoldsUpNoOtherSession(t *testing.T) {
	h := newHarness(t)
	slow := newSlowSource(openEvent())
	done := openSlow(t, h, "slow", slow)

	other := make(chan error, 1)
	go func() {
		s, err := h.c.Open(t.Context(), "other", newFakeSource(openEvent()))
		if err == nil {
			t.Cleanup(s.Stop)
		}
		other <- err
	}()
	select {
	case err := <-other:
		if err != nil {
			t.Fatalf("Open(other) while slow opens: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Open(other) waited for the slow session's Open")
	}
	if err := h.c.Claim("claimed"); err != nil {
		t.Errorf("Claim while slow opens: %v", err)
	}
	if _, err := h.c.Open(t.Context(), "slow", newFakeSource()); err == nil || !strings.Contains(err.Error(), "already open") {
		t.Errorf("second Open(slow) while it opens: %v, want already open", err)
	}

	slow.free()
	if err := <-done; err != nil {
		t.Fatalf("Open(slow): %v", err)
	}
	storedAtLeast(t, h.fs, "slow", 1)
}

// Close while a session is still opening returns without waiting for it,
// and that Open then fails as closed and starts no stream.
func TestCloseDuringAnOpenStartsNothing(t *testing.T) {
	h := newHarness(t)
	slow := newSlowSource(openEvent())
	done := openSlow(t, h, "slow", slow)

	closed := make(chan struct{})
	go func() { h.c.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for a session still opening")
	}
	slow.free()
	if err := <-done; err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("Open(slow) after Close: %v, want the client closed", err)
	}
	time.Sleep(50 * time.Millisecond) // a stream started anyway would have posted by now
	if got := h.fs.stored("slow"); len(got) != 0 {
		t.Errorf("the session opening at Close was streamed: %d events", len(got))
	}
}

// A 503's Retry-After is honoured: the retry waits at least that long, even
// when the backoff would retry sooner.
func TestRetryAfterIsHonoured(t *testing.T) {
	h := newHarness(t, func(c *livestream.Config) { c.MinBackoff, c.MaxBackoff = time.Millisecond, time.Millisecond })
	h.fs.script("s1", fault{status: http.StatusServiceUnavailable, retryAfter: "1"})
	events := session(2, true)
	s := h.open("s1", newFakeSource(events...))
	if err := waitDone(t, s); err != nil {
		t.Fatal(err)
	}
	posts := h.fs.postsOfS1()
	if len(posts) < 2 {
		t.Fatalf("%d POSTs, want the refused one and its retry", len(posts))
	}
	if d := posts[1].at.Sub(posts[0].at); d < time.Second || d > 3*time.Second {
		t.Errorf("retried %v after a 503 with Retry-After: 1, want 1 to 2 s", d)
	}
	checkStored(t, h.fs, "s1", events)
}
