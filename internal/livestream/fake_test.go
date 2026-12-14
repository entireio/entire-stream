package livestream_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The fake server's limits are the real ingest's.
const (
	serverMaxBody   = 4 << 20
	serverMaxEvents = 500
	testRepo        = "repo-1"
	goodToken       = "good-token"
)

// storedEvent is an event as the fake server keeps it.
type storedEvent struct {
	Seq  int64           `json:"seq"`
	TS   string          `json:"ts"`
	Kind string          `json:"kind"`
	Turn int             `json:"turn,omitempty"`
	Body json.RawMessage `json:"body"`
}

// fakeSession is the server's state of one session.
type fakeSession struct {
	streamID string
	events   []storedEvent
	closed   bool
	down     bool   // answer 503 to every POST
	lowAck   *int64 // answer 200 with this ack to every POST, storing nothing
	faults   []fault
	inFlight int
}

// fault scripts the answer to one POST of a session.
type fault struct {
	status     int    // answer this instead of handling the POST
	body       string // with this body
	retryAfter string // and this Retry-After header, if set
	// afterStore handles the POST first (storing its events), then mutates
	// the session; the answer reports the mutated state.
	afterStore func(*fakeSession)
	// dropAfterStore stores the events, then cuts the connection without
	// answering: the client sees a network error.
	dropAfterStore bool
	// drop cuts the connection without storing or answering.
	drop bool
	// before mutates the session before the POST is handled (e.g. the
	// server lost events).
	before func(*fakeSession)
	// hang blocks until the client gives up on the request.
	hang bool
}

// post records one POST the fake server received.
type post struct {
	session string
	events  int
	bytes   int
	at      time.Time
}

// fakeServer models entire-api's live-session ingest: per-stream contiguous
// ack, duplicates dropped, gaps refused, session.open first, closed
// sessions, newer streams replacing older ones, and the body limits.
type fakeServer struct {
	t   *testing.T
	srv *httptest.Server

	mu          sync.Mutex
	sessions    map[string]*fakeSession
	posts       []post
	maxInFlight int
	hung        chan struct{} // signalled when a hang fault starts
	// maxBytes, when set, caps a stream's stored event bodies as the
	// server's session limit does: a POST whose new events would take the
	// stream past it is refused whole, 413 session_too_large.
	maxBytes int
}

// setMaxBytes sets the session size limit (fakeServer.maxBytes).
func (fs *fakeServer) setMaxBytes(n int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.maxBytes = n
}

// bodyBytes is the size of events' bodies, as the server counts a session.
func bodyBytes(events []storedEvent) int {
	n := 0
	for _, e := range events {
		n += len(e.Body)
	}
	return n
}

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	fs := &fakeServer{t: t, sessions: map[string]*fakeSession{}, hung: make(chan struct{}, 16)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", fs.handle)
	fs.srv = httptest.NewServer(mux)
	t.Cleanup(fs.srv.Close)
	return fs
}

func (fs *fakeServer) session(id string) *fakeSession {
	s, ok := fs.sessions[id]
	if !ok {
		s = &fakeSession{}
		fs.sessions[id] = s
	}
	return s
}

// script queues faults for the next POSTs of session id.
func (fs *fakeServer) script(id string, faults ...fault) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	s := fs.session(id)
	s.faults = append(s.faults, faults...)
}

// setDown makes every POST of session id fail with 503 (or not).
func (fs *fakeServer) setDown(id string, down bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.session(id).down = down
}

// setLowAck makes every POST of session id answer 200 with ack, storing
// nothing (a confused server), or, with nil, handled normally again.
func (fs *fakeServer) setLowAck(id string, ack *int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.session(id).lowAck = ack
}

// stored returns a copy of session id's events.
func (fs *fakeServer) stored(id string) []storedEvent {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return append([]storedEvent(nil), fs.session(id).events...)
}

// postsOfS1 returns the POSTs of session s1, the session of most tests.
func (fs *fakeServer) postsOfS1() []post {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var out []post
	for _, p := range fs.posts {
		if p.session == "s1" {
			out = append(out, p)
		}
	}
	return out
}

// hijackClose cuts the connection without an answer.
func hijackClose(t *testing.T, w http.ResponseWriter) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		t.Error("response writer cannot hijack")
		return
	}
	conn, _, err := hj.Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		return // the client went away; it retries
	}
}

func refuse(w http.ResponseWriter, status int, code string, ack *int64) {
	body := map[string]any{"code": code, "error": code}
	if ack != nil {
		body["ack"] = *ack
	}
	writeJSON(w, status, body)
}

func validULID(s string) bool {
	if len(s) != 26 || s[0] > '7' {
		return false
	}
	for _, c := range s {
		if !strings.ContainsRune("0123456789ABCDEFGHJKMNPQRSTVWXYZ", c) {
			return false
		}
	}
	return true
}

func (fs *fakeServer) handle(w http.ResponseWriter, r *http.Request) {
	id, streamID := r.PathValue("session"), r.PathValue("stream")
	data, err := io.ReadAll(io.LimitReader(r.Body, serverMaxBody+1))
	if err != nil {
		return
	}

	fs.mu.Lock()
	s := fs.session(id)
	s.inFlight++
	fs.maxInFlight = max(fs.maxInFlight, s.inFlight)
	fs.posts = append(fs.posts, post{session: id, bytes: len(data), at: time.Now()})
	pi := len(fs.posts) - 1
	var f fault
	if len(s.faults) > 0 {
		f, s.faults = s.faults[0], s.faults[1:]
	}
	fs.mu.Unlock()
	defer func() {
		fs.mu.Lock()
		s.inFlight--
		fs.mu.Unlock()
	}()

	switch {
	case f.drop:
		hijackClose(fs.t, w)
		return
	case f.hang:
		fs.hung <- struct{}{}
		<-r.Context().Done()
		return
	case f.status != 0:
		w.Header().Set("Content-Type", "application/json")
		if f.retryAfter != "" {
			w.Header().Set("Retry-After", f.retryAfter)
		}
		w.WriteHeader(f.status)
		if _, err := io.WriteString(w, f.body); err != nil {
			return // the client went away; it retries
		}
		return
	}

	fs.mu.Lock()
	defer fs.mu.Unlock()
	if f.before != nil {
		f.before(s)
	}
	if s.lowAck != nil {
		writeJSON(w, http.StatusOK, struct {
			Ack int64 `json:"ack"`
		}{*s.lowAck})
		return
	}
	switch {
	case r.Header.Get("Authorization") != "Bearer "+goodToken:
		refuse(w, http.StatusUnauthorized, "unauthorized", nil)
		return
	case r.PathValue("repo") != testRepo:
		refuse(w, http.StatusConflict, "wrong_cell", nil)
		return
	case s.down:
		refuse(w, http.StatusServiceUnavailable, "unavailable", nil)
		return
	case !validULID(streamID):
		refuse(w, http.StatusUnprocessableEntity, "invalid_stream_id", nil)
		return
	case len(data) > serverMaxBody:
		refuse(w, http.StatusRequestEntityTooLarge, "batch_too_large", nil)
		return
	}
	var req struct {
		Events []storedEvent `json:"events"`
	}
	if json.Unmarshal(data, &req) != nil || len(req.Events) == 0 {
		refuse(w, http.StatusBadRequest, "invalid_event", nil)
		return
	}
	fs.posts[pi].events = len(req.Events)
	if len(req.Events) > serverMaxEvents {
		refuse(w, http.StatusRequestEntityTooLarge, "batch_too_large", nil)
		return
	}
	for i, e := range req.Events {
		if i > 0 && e.Seq != req.Events[i-1].Seq+1 {
			refuse(w, http.StatusBadRequest, "invalid_event", nil)
			return
		}
		if _, err := time.Parse("2006-01-02T15:04:05.000Z07:00", e.TS); err != nil {
			refuse(w, http.StatusBadRequest, "invalid_event", nil)
			return
		}
	}
	switch {
	case s.streamID == "" || streamID > s.streamID:
		s.streamID, s.events, s.closed = streamID, nil, false
	case streamID < s.streamID:
		refuse(w, http.StatusConflict, "stream_superseded", nil)
		return
	}
	ack := int64(len(s.events))
	var fresh []storedEvent
	for _, e := range req.Events {
		if e.Seq > ack {
			fresh = append(fresh, e)
		}
	}
	switch {
	case len(fresh) == 0:
		writeJSON(w, http.StatusOK, map[string]int64{"ack": ack})
		return
	case s.closed:
		refuse(w, http.StatusConflict, "session_closed", &ack)
		return
	case fresh[0].Seq != ack+1:
		refuse(w, http.StatusConflict, "seq_gap", &ack)
		return
	case ack == 0 && fresh[0].Kind != "session.open":
		refuse(w, http.StatusBadRequest, "invalid_event", nil)
		return
	case fs.maxBytes > 0 && bodyBytes(s.events)+bodyBytes(fresh) > fs.maxBytes:
		refuse(w, http.StatusRequestEntityTooLarge, "session_too_large", nil)
		return
	}
	for _, e := range fresh {
		s.events = append(s.events, e)
		if e.Kind == "session.close" {
			s.closed = true
		}
	}
	if f.afterStore != nil {
		f.afterStore(s)
	}
	if f.dropAfterStore {
		hijackClose(fs.t, w)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"ack": int64(len(s.events))})
}

// fakeSource is a deterministic Source over a growing list of events.
type fakeSource struct {
	mu      sync.Mutex
	events  []livestream.Event
	next    int // index of the event Next returns
	resets  []int64
	ready   chan struct{}
	format  string
	changed bool // the next Next returns ErrSourceChanged
}

func newFakeSource(events ...livestream.Event) *fakeSource {
	return &fakeSource{events: events, ready: make(chan struct{}, 1), format: "fake/1"}
}

// replace swaps the events for others, as a replaced transcript would: the
// next Next reports ErrSourceChanged.
func (f *fakeSource) replace(events ...livestream.Event) {
	f.mu.Lock()
	f.events, f.changed = events, true
	f.mu.Unlock()
	select {
	case f.ready <- struct{}{}:
	default:
	}
}

// add appends events and signals Ready.
func (f *fakeSource) add(events ...livestream.Event) {
	f.mu.Lock()
	f.events = append(f.events, events...)
	f.mu.Unlock()
	select {
	case f.ready <- struct{}{}:
	default:
	}
}

func (f *fakeSource) ResetTo(seq int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resets = append(f.resets, seq)
	if seq < 1 || seq-1 > int64(len(f.events)) {
		return fmt.Errorf("fake source: seq %d is beyond its %d events: %w", seq, len(f.events), livestream.ErrSourceChanged)
	}
	f.next, f.changed = int(seq-1), false
	return nil
}

func (f *fakeSource) Next() (livestream.Event, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.changed {
		return livestream.Event{}, false, fmt.Errorf("fake source: replaced: %w", livestream.ErrSourceChanged)
	}
	if f.next >= len(f.events) {
		return livestream.Event{}, false, nil
	}
	e := f.events[f.next]
	f.next++
	return e, true, nil
}

func (f *fakeSource) Ready() <-chan struct{} { return f.ready }

func (f *fakeSource) Format() string { return f.format }

func (f *fakeSource) resetsSeen() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.resets...)
}

var t0 = time.Date(2026, 10, 21, 12, 0, 0, 123_000_000, time.UTC)

func openEvent() livestream.Event {
	return livestream.Event{Kind: "session.open", TS: t0, Body: json.RawMessage(`{"agent":"Claude Code"}`)}
}

func recordEvent(n int) livestream.Event {
	return livestream.Event{Kind: "records", Turn: 1, TS: t0.Add(time.Duration(n) * time.Millisecond),
		Body: json.RawMessage(fmt.Sprintf(`{"records":[{"op":"message","id":"m%d"}]}`, n))}
}

func bigEvent(n, size int) livestream.Event {
	return livestream.Event{Kind: "records", TS: t0,
		Body: json.RawMessage(fmt.Sprintf(`{"n":%d,"pad":"%s"}`, n, strings.Repeat("x", size)))}
}

func closeEvent() livestream.Event {
	return livestream.Event{Kind: "session.close", TS: t0, Body: json.RawMessage(`{"reason":"ended"}`)}
}

// session returns session.open, n records and, if closed, session.close.
func session(n int, closed bool) []livestream.Event {
	out := []livestream.Event{openEvent()}
	for i := 1; i <= n; i++ {
		out = append(out, recordEvent(i))
	}
	if closed {
		out = append(out, closeEvent())
	}
	return out
}

// fakeCreds returns a token and target, which can be stale until refreshed.
type fakeCreds struct {
	mu             sync.Mutex
	token          string
	afterRefresh   string // token after RefreshToken; "" keeps token
	apiURL, repoID string
	freshRepoID    string // repo ID after RefreshTarget; "" keeps repoID
	targetFails    int    // the next Target calls that fail
	tokenRefreshes int
	targetRefresh  int
}

func (c *fakeCreds) Token(context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.token, nil
}

func (c *fakeCreds) Target(context.Context) (string, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.targetFails > 0 {
		c.targetFails--
		return "", "", errors.New("repo view: temporarily unavailable")
	}
	return c.apiURL, c.repoID, nil
}

func (c *fakeCreds) RefreshToken(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tokenRefreshes++
	if c.afterRefresh != "" {
		c.token = c.afterRefresh
	}
	return nil
}

func (c *fakeCreds) RefreshTarget(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.targetRefresh++
	if c.freshRepoID != "" {
		c.repoID = c.freshRepoID
	}
	return nil
}

func (c *fakeCreds) refreshes() (token, target int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tokenRefreshes, c.targetRefresh
}

// harness is a client wired to a fake server, with fast timing.
type harness struct {
	t     *testing.T
	fs    *fakeServer
	creds *fakeCreds
	hc    *http.Client
	cfg   livestream.Config
	c     *livestream.Client

	mu      sync.Mutex
	reports []string
}

type option func(*livestream.Config)

func newHarness(t *testing.T, opts ...option) *harness {
	t.Helper()
	fs := newFakeServer(t)
	h := &harness{
		t: t, fs: fs,
		creds: &fakeCreds{token: goodToken, apiURL: fs.srv.URL + "/", repoID: testRepo},
		hc:    &http.Client{Transport: &http.Transport{}},
	}
	t.Cleanup(h.hc.CloseIdleConnections)
	cfg := livestream.Config{
		Credentials: h.creds,
		HTTPClient:  h.hc,
		FlushDelay:  2 * time.Millisecond,
		MinBackoff:  time.Millisecond,
		MaxBackoff:  10 * time.Millisecond,
		Report: func(line string) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.reports = append(h.reports, line)
		},
	}
	for _, o := range opts {
		o(&cfg)
	}
	h.cfg = cfg
	h.c = livestream.NewClient(cfg)
	t.Cleanup(func() { h.c.Close() })
	return h
}

// withState gives the client a stream state directory.
func withState(dir string) option {
	return func(c *livestream.Config) { c.StateDir = dir }
}

// restart closes the client and starts a new one with the same config, as a
// new process on the same checkout would.
func (h *harness) restart() {
	h.c.Close()
	h.c = livestream.NewClient(h.cfg)
}

func (h *harness) open(id string, src livestream.Source) *livestream.Stream {
	h.t.Helper()
	s, err := h.c.Open(h.t.Context(), id, src)
	if err != nil {
		h.t.Fatalf("Open(%s): %v", id, err)
	}
	h.t.Cleanup(s.Stop)
	return s
}

func (h *harness) reported(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.reports {
		if strings.Contains(r, substr) {
			return true
		}
	}
	return false
}

// waitDone waits for the stream to end and returns why: nil once its
// session.close is acked, as Flush on an ended stream returns.
func waitDone(t *testing.T, s *livestream.Stream) error {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("stream did not end")
	}
	return s.Flush(t.Context())
}

// storedAtLeast waits until the server stored n events of session id.
func storedAtLeast(t *testing.T, fs *fakeServer, id string, n int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d events of %s stored", n, id), func() bool { return len(fs.stored(id)) >= n })
}

// eventually polls cond for up to 10 s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// checkStored asserts the server has every event of want exactly once, in
// order, numbered from 1.
func checkStored(t *testing.T, fs *fakeServer, id string, want []livestream.Event) {
	t.Helper()
	got := fs.stored(id)
	if len(got) != len(want) {
		t.Fatalf("server stored %d events of %s, want %d", len(got), id, len(want))
	}
	for i, g := range got {
		w := want[i]
		if g.Seq != int64(i+1) || g.Kind != w.Kind || g.Turn != w.Turn || string(g.Body) != string(w.Body) ||
			g.TS != w.TS.UTC().Format("2006-01-02T15:04:05.000Z07:00") {
			t.Fatalf("stored event %d = %+v, want seq %d %+v", i, g, i+1, w)
		}
	}
}

// serverError returns err as a *ServerError, or nil.
func serverError(err error) *livestream.ServerError {
	var se *livestream.ServerError
	if errors.As(err, &se) {
		return se
	}
	return nil
}
