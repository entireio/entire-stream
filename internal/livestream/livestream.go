// Package livestream speaks entire-api's live-session ingest: it numbers the
// events of each stream, buffers and POSTs them, follows the server's acks,
// retries, and keeps a thin stream state on disk so a stream resumes after a
// restart. It knows nothing about agents or transcripts: events come from a
// Source that can produce them again from any sequence number.
package livestream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// Event is one stream event before it is numbered. The client assigns seq.
type Event struct {
	Kind string // "session.open", "records", "session.close"
	Turn int    // 0 = no turn
	TS   time.Time
	Body json.RawMessage
	// Pos is how far into its input (a transcript's bytes, for one) the
	// source had read when it produced the event: the input the events up
	// to this one cover. 0 when the source doesn't tell. It is not sent;
	// the stream saves the acked event's as its state's SourcePos.
	Pos int64
}

// Positioner is a Source that tells how far into its input it has read:
// Position is the input every event it produced so far covers, read past
// the last one (lines that produced no event). The stream asks it when the
// source has nothing more, so that input left after the last event counts
// as sent once that event is acked.
type Positioner interface {
	Position() int64
}

// position is src's Position, or 0 when it doesn't tell.
func position(src Source) int64 {
	if p, ok := src.(Positioner); ok {
		return p.Position()
	}
	return 0
}

// Event kinds the client treats specially.
const (
	kindClose = "session.close"
)

// Source is a deterministic event sequence: for the same input, event N is
// always the same content, so the client can resend from any seq by seeking.
// The client calls a Source from one goroutine only.
//
// When ResetTo or Next returns an error matching ErrSourceChanged, the
// source can no longer produce the events it produced before: the stream
// starts a new stream from seq 1 instead of stopping. Any other error stops
// the stream.
type Source interface {
	// ResetTo positions the source so that the next event Next returns is seq
	// (1-based).
	ResetTo(seq int64) error
	// Next returns the next available event; ok is false when nothing new is
	// available yet.
	Next() (e Event, ok bool, err error)
	// Ready is signalled when Next may return more events.
	Ready() <-chan struct{}
	// Format names the event format (adapter and event rules). A stream
	// whose saved format differs is restarted from seq 1.
	Format() string
}

// Windower is a Source that can start a stream with only the latest part of
// its history, for a session too large to stream whole: the server refuses
// a stream past its session size limit (413 session_too_large). The window
// is a fallback: a new stream starts whole (SetWindow(0), then ResetTo(1)),
// whatever its size, for the server to keep or compact; only on a
// session_too_large does the client start a new stream with Window instead
// of stopping. It resumes a saved stream with SetWindow, then ResetTo.
type Windower interface {
	Source
	// Window positions the source at seq 1 of a new stream that carries the
	// latest history whose event bodies fit in budget bytes, and returns
	// where that window starts in the source's input, in a form the
	// agent's rewrites of earlier input that the source carries on over
	// can't move (sessionsource: a line number): 0 when the whole history
	// fits, and nothing is left out. From then on the events the
	// source produces (ResetTo, Next) are a function of its input and that
	// start, as without a window they are of its input alone.
	Window(budget int64) (start int64, err error)
	// SetWindow sets the window (Window's start and the budget it was
	// made with, both saved with the stream; 0, 0 for none) of the stream
	// the next ResetTo positions the source in: a saved stream's, when it
	// resumes, or a whole one's.
	SetWindow(start, budget int64)
}

// Credentials provides the bearer token and the repo's API target. Every
// stream of a Client calls it, so it must be safe for concurrent use.
type Credentials interface {
	Token(ctx context.Context) (string, error)
	Target(ctx context.Context) (apiURL, repoID string, err error)
	// RefreshToken drops the cached token (after a 401).
	RefreshToken(ctx context.Context) error
	// RefreshTarget drops the cached target (after a 409 wrong_cell).
	RefreshTarget(ctx context.Context) error
}

// Config configures a Client.
type Config struct {
	Credentials Credentials
	// StateDir is the stream state directory, e.g.
	// <checkout>/.entire/tmp/streams: a file per session with its stream and
	// last ack, so a new client resumes it. The client creates the directory
	// (0700) if missing and writes the files 0600. It locks a session's file
	// when it first claims or opens the session and holds the lock until
	// Close, so clients on one checkout stream different sessions side by
	// side but never the same one. A symbolic link at the directory is
	// refused (Err), at a session's file or lock its Claim and Open. Keeping
	// the directory out of git is the caller's job. Empty keeps the state in
	// memory: every client starts new streams.
	StateDir string
	// Holder says who this client is, e.g. "entire stream claude": it is
	// written, with this process's pid and the time, in each session lock the
	// client takes, so a client refused that session (a *LockedError) can say
	// who streams it. It must carry no secret or content.
	Holder string
	// Version is this client's build, e.g. entire-stream's "0.1.0
	// (3efb0231a2b4)": a new stream's state file saves it as the build that
	// started the stream (the one whose session.open the server has), and a
	// resumed stream keeps what was saved. It must carry no secret or content.
	Version string
	Report  func(string) // user-visible status lines; nil discards them. Calls are serialized.

	// HTTPClient sends the POSTs. Nil uses a client of its own whose
	// transport carries every stream over one HTTP/2 connection and which
	// never follows a redirect (see noRedirect).
	HTTPClient *http.Client
	// FlushDelay is how long the first unsent event waits for others to
	// batch with; zero means 250 ms.
	FlushDelay time.Duration
	// MinBackoff is the shortest retry delay after a network error, 5xx or
	// 429. The longest doubles with each failure in a row, from MinBackoff
	// up to MaxBackoff, and each delay is drawn at random between the two,
	// so streams that failed together don't retry together. A 429 or 503's
	// Retry-After makes the delay at least that (up to a minute). Zero
	// means 250 ms and 10 s.
	MinBackoff time.Duration
	// MaxBackoff caps the retry delay; see MinBackoff.
	MaxBackoff time.Duration
	// WindowBudget is the event body bytes a new stream of a Windower
	// carries at most from the session's history (Windower.Window); a
	// window refused for size is halved, at most maxHalvings times. Zero
	// means defaultWindowBudget, half the server's 32 MiB per session.
	WindowBudget int64
}

// Defaults and the server's limits (with headroom: its body limit is 4 MiB).
const (
	defaultFlushDelay = 250 * time.Millisecond
	defaultMinBackoff = 250 * time.Millisecond
	defaultMaxBackoff = 10 * time.Second

	flushBytes       = 1 << 20 // buffered bytes that trigger a flush right away
	maxBatchEvents   = 500     // events per POST
	maxBatchBytes    = 3 << 20 // body bytes per POST
	maxResponseBytes = 64 << 10
	requestTimeout   = time.Minute
	maxRetryAfter    = time.Minute // the longest Retry-After honoured

	// defaultWindowBudget is a new stream's history at most (Windower),
	// half the server's 32 MiB per session: the session streams on live
	// for as much again before it meets the limit.
	defaultWindowBudget = 16 << 20
	// maxHalvings bounds how often a window refused for size is halved
	// and tried again before the stream stops.
	maxHalvings = 3
)

// ErrStopped is a stream's error after Stop.
var ErrStopped = errors.New("live stream stopped")

// ErrUnauthorized stops every stream of a Client: the server refused the
// token twice in a row, also after refreshing it. Logging in again and
// restarting fixes it.
var ErrUnauthorized = errors.New("the server refused the login (401 after a token refresh); log in again and restart")

// ServerError is a refusal from the server that stops a stream.
type ServerError struct {
	StatusCode int    // HTTP status
	Code       string // the server's error code, e.g. "stream_superseded"; may be empty
	Message    string // the server's message, or the start of its response body
}

// Error describes the refusal and, for the expected ones, what it means.
func (e *ServerError) Error() string {
	what := fmt.Sprintf("server refused the events: %d %s", e.StatusCode, http.StatusText(e.StatusCode))
	if e.Code != "" {
		what += " (" + e.Code + ")"
	}
	if e.Message != "" {
		what += ": " + e.Message
	}
	switch e.Code {
	case codeStreamSuperseded:
		// The server's message already says a newer stream has it.
		what += " (another observer, on another checkout or machine, streams this session now; this one leaves it to that one)"
	case codeSessionTooLarge:
		what += "; the session is too large to stream live: the viewer keeps what was sent, and the session's checkpoint keeps the full record"
	}
	if e.StatusCode >= 300 && e.StatusCode < 400 {
		what += " (a redirect, not followed: the login goes only to the configured API URL)"
	}
	return what
}

// Client carries every stream of one process over one connection.
type Client struct {
	cfg  Config
	http *http.Client

	// ctx is cancelled with the client's fatal error (ErrUnauthorized); every
	// stream's context derives from it.
	ctx  context.Context
	fail context.CancelCauseFunc

	// state is the stream state; nil when it could not be opened (stateErr
	// says why), which fails every Open.
	state    *stateStore
	stateErr error

	mu       sync.Mutex
	sessions map[string]*Stream // open streams by session ID; nil while Open opens one
	closed   bool

	reportMu sync.Mutex

	// randN returns a random duration in [0, n) for n > 0: the retry
	// delays' jitter. Tests replace it.
	randN func(n time.Duration) time.Duration
}

// noRedirect is the client's redirect policy: never follow one. The token
// goes only to the API URL the credentials vetted; Go would copy it to a
// redirect on the same domain even over plain http, and a 307 or 308 would
// send the batch again. The 3xx itself comes back as the answer, a refusal
// that stops the stream (the API never redirects its ingest).
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// errClientClosed is Open's error after Close.
var errClientClosed = errors.New("live stream client closed")

// NewClient returns a client for cfg. It opens Config.StateDir right away;
// if that fails, every Open returns the error (Err). Call Close when done.
func NewClient(cfg Config) *Client {
	if cfg.FlushDelay <= 0 {
		cfg.FlushDelay = defaultFlushDelay
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = defaultMinBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	cfg.MaxBackoff = max(cfg.MaxBackoff, cfg.MinBackoff)
	if cfg.WindowBudget <= 0 {
		cfg.WindowBudget = defaultWindowBudget
	}
	hc := cfg.HTTPClient
	if hc == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone() //nolint:errcheck,forcetypeassert // the standard library's DefaultTransport is an *http.Transport
		hc = &http.Client{Transport: transport, CheckRedirect: noRedirect}
	}
	ctx, fail := context.WithCancelCause(context.Background())
	c := &Client{cfg: cfg, http: hc, ctx: ctx, fail: fail, sessions: map[string]*Stream{}, randN: rand.N[time.Duration]}
	c.state, c.stateErr = openState(cfg.StateDir, cfg.Holder)
	return c
}

// Err returns why the stream state directory could not be opened, or nil.
// Every Open fails with it, so a caller can refuse to start before anything
// else.
func (c *Client) Err() error { return c.stateErr }

// Claim takes session sessionID's stream state lock now, as Open would, so a
// caller can refuse before anything starts when another observer streams
// the session (ErrSessionLocked, naming the lock file). The client holds it
// until Close; claiming a session it holds already does nothing.
func (c *Client) Claim(sessionID string) error {
	if sessionID == "" {
		return errors.New("claim live stream: empty session id")
	}
	if c.stateErr != nil {
		return fmt.Errorf("claim live stream %s: %w", sessionID, c.stateErr)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return fmt.Errorf("claim live stream %s: %w", sessionID, errClientClosed)
	}
	if err := c.state.claim(sessionID, c.report); err != nil {
		return fmt.Errorf("claim live stream %s: %w", sessionID, err)
	}
	return nil
}

// Close stops every open stream (as Stop does: they stay open for a later
// resume) and releases the sessions' stream state locks. Open fails afterwards.
// Closing twice does nothing.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	streams := make([]*Stream, 0, len(c.sessions))
	for _, s := range c.sessions {
		if s != nil { // nil: still opening; Open sees closed and starts nothing
			streams = append(streams, s)
		}
	}
	c.mu.Unlock()
	for _, s := range streams {
		s.Stop()
	}
	if c.state != nil {
		c.state.close(c.report)
	}
}

// Open starts (or resumes) the stream of sessionID, reading events from src.
// ctx bounds the target lookup and is checked before the session is opened;
// it does not cut short src.ResetTo, which takes no context (a long source
// read again, an open it retries: up to 2 s each for sessionsource, twice
// when a resume falls back to a new stream). The stream runs until Stop,
// its end, or the client's failure. A session has at most one open stream
// per client.
func (c *Client) Open(ctx context.Context, sessionID string, src Source) (*Stream, error) {
	switch {
	case sessionID == "":
		return nil, errors.New("open live stream: empty session id")
	case src == nil:
		return nil, errors.New("open live stream: nil source")
	case c.cfg.Credentials == nil:
		return nil, errors.New("open live stream: no credentials")
	}
	if c.stateErr != nil {
		return nil, fmt.Errorf("open live stream %s: %w", sessionID, c.stateErr)
	}
	if err := context.Cause(c.ctx); err != nil {
		return nil, fmt.Errorf("open live stream %s: %w", sessionID, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("open live stream %s: %w", sessionID, err)
	}
	// The target the saved stream must match. A lookup that fails now is
	// retried by the first POST, as before; the stream then resumes as if
	// the target were unchanged and saves the one it finds.
	target := ""
	if apiURL, repoID, err := c.cfg.Credentials.Target(ctx); err == nil {
		target = targetOf(apiURL, repoID)
	}
	// The session is reserved under the client's lock (a nil entry: a
	// second Open of it is refused) and opened without it: claiming its
	// state lock and reading its source again up to the saved ack (a long
	// transcript, an open the source retries) hold up only this session,
	// not another's Open, Claim or end, nor Close.
	c.mu.Lock()
	_, open := c.sessions[sessionID]
	switch {
	case c.closed:
		c.mu.Unlock()
		return nil, fmt.Errorf("open live stream %s: %w", sessionID, errClientClosed)
	case open:
		c.mu.Unlock()
		return nil, fmt.Errorf("open live stream %s: already open", sessionID)
	}
	c.sessions[sessionID] = nil
	c.mu.Unlock()

	s, err := c.open(sessionID, target, src)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil && c.closed {
		// Close ran meanwhile, without this stream to stop: it doesn't start.
		s.cancel()
		err = errClientClosed
	}
	if err != nil {
		delete(c.sessions, sessionID)
		return nil, fmt.Errorf("open live stream %s: %w", sessionID, err)
	}
	c.sessions[sessionID] = s
	go s.run()
	return s, nil
}

// open is Open's work for a reserved session: its state lock, and where its
// stream starts (begin).
func (c *Client) open(sessionID, target string, src Source) (*Stream, error) {
	if err := c.state.claim(sessionID, c.report); err != nil {
		return nil, err
	}
	format := src.Format()
	st, err := c.begin(sessionID, format, target, src)
	if err != nil {
		return nil, err
	}
	return newStream(c, sessionID, format, target, src, st), nil
}

// targetOf is how a stream's target is saved: "<repo ID> <API URL>".
func targetOf(apiURL, repoID string) string { return repoID + " " + apiURL }

// streamState is what a stream needs to start sending: which stream carries
// the session, and the last seq the server is known to have.
type streamState struct {
	streamID string
	lastAck  int64
	version  string // the build that started the stream (Config.Version then)
	pos      int64  // the source's position after event lastAck (Event.Pos)
	window   int64  // the window's start (Windower), 0 for none
	budget   int64  // the budget the window was made with, 0 for a whole stream
	sizeEnd  int64  // where the source ended when the stream gave up for size, else 0
}

// begin decides how the stream of session id starts and positions src
// there. A saved stream that is open, has the same format and went to the
// same target resumes after its last ack (the server's first answer
// corrects that ack if it is off); otherwise, or when src can no longer
// produce the saved events, a new stream starts from seq 1.
func (c *Client) begin(id, format, target string, src Source) (streamState, error) {
	e, ok := c.state.get(id)
	switch {
	case !ok || e.Closed:
	case e.Format != savedFormat(format, e.Window):
		c.report("live stream %s: the event format changed (%s, was %s); starting a new stream", id, savedFormat(format, e.Window), e.Format)
	case e.Target != "" && target != "" && e.Target != target:
		c.report("live stream %s: its saved stream went to another API or repo; starting a new stream", id)
	default:
		if w, ok := src.(Windower); ok {
			w.SetWindow(e.Window, e.Budget)
		}
		err := src.ResetTo(e.LastAck + 1)
		if err == nil {
			return streamState{streamID: e.StreamID, lastAck: e.LastAck, version: e.Version, pos: position(src), window: e.Window, budget: e.Budget, sizeEnd: e.SizeEnd}, nil
		}
		if !errors.Is(err, ErrSourceChanged) {
			return streamState{}, fmt.Errorf("read events again from %d: %w", e.LastAck+1, err)
		}
		c.report("live stream %s: %v; starting a new stream", id, err)
	}
	return c.startNew(id, format, target, e.StreamID, src, 0)
}

// windowMark ends the saved format of a windowed stream (savedFormat).
const windowMark = " +window"

// savedFormat is the format a stream's state records for a stream of a
// source of format, whose window starts at window (0 for none): format, or
// for a windowed stream format with windowMark. A stream without a window
// has the events of a build without windows, and resumes on either; a
// windowed one's state has a format no build without windows has (one
// ignores the window field), so such a build starts a new stream rather
// than resume it as a whole one.
func savedFormat(format string, window int64) string {
	if window == 0 {
		return format
	}
	return format + windowMark
}

// startNew starts a new stream of session id, replacing stream prev (or
// ""): a fresh ULID that sorts after prev, src at seq 1, and the state
// entry replaced. With budget 0 the stream carries the whole history; else
// (after a session_too_large) a Windower's history is windowed to budget
// bytes.
func (c *Client) startNew(id, format, target, prev string, src Source, budget int64) (streamState, error) {
	streamID, err := ulids.nextAfter(time.Now(), prev)
	if err != nil {
		return streamState{}, err
	}
	var window int64
	w, ok := src.(Windower)
	switch {
	case ok && budget > 0:
		if window, err = w.Window(budget); err != nil {
			return streamState{}, fmt.Errorf("read events from the start: %w", err)
		}
	default:
		budget = 0
		if ok {
			w.SetWindow(0, 0) // whole, whatever window the stream it replaces had
		}
		if err := src.ResetTo(1); err != nil {
			return streamState{}, fmt.Errorf("read events from the start: %w", err)
		}
	}
	c.state.put(id, stateEntry{StreamID: streamID, Format: savedFormat(format, window), Target: target, Version: c.cfg.Version, SourcePos: new(int64), Window: window, Budget: budget}, true, 0, c.report)
	return streamState{streamID: streamID, version: c.cfg.Version, window: window, budget: budget}, nil
}

// forget removes an ended stream from the open sessions.
func (c *Client) forget(s *Stream) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sessions[s.sessionID] == s {
		delete(c.sessions, s.sessionID)
	}
}

// report sends a user-visible line to Config.Report.
func (c *Client) report(format string, args ...any) {
	if c.cfg.Report == nil {
		return
	}
	c.reportMu.Lock()
	defer c.reportMu.Unlock()
	c.cfg.Report(fmt.Sprintf(format, args...))
}

// unauthorized stops the client and all its streams with ErrUnauthorized.
func (c *Client) unauthorized() {
	if context.Cause(c.ctx) == nil {
		c.report("live stream: %v", ErrUnauthorized)
	}
	c.fail(ErrUnauthorized)
}

// backoff is the longest delay before retry n (1-based): MinBackoff
// doubled n-1 times, up to MaxBackoff.
func (c *Client) backoff(n int) time.Duration {
	d := c.cfg.MinBackoff
	for i := 1; i < n && d < c.cfg.MaxBackoff; i++ {
		d *= 2
	}
	return min(d, c.cfg.MaxBackoff)
}

// retryDelay is the delay before retry n (1-based): drawn at random
// between MinBackoff and backoff(n), so streams that failed together (a
// server outage) spread their retries instead of retrying in step. after is
// the server's Retry-After, or 0: the delay is then after plus a random
// part of up to after again (or of the backoff, when shorter), so streams
// told the same time don't all come back at it.
func (c *Client) retryDelay(n int, after time.Duration) time.Duration {
	if after > 0 {
		after = min(after, maxRetryAfter)
		return after + c.jitter(min(after, c.backoff(n)))
	}
	return c.cfg.MinBackoff + c.jitter(c.backoff(n)-c.cfg.MinBackoff)
}

// jitter is a random duration in [0, d], 0 when d is not positive.
func (c *Client) jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return c.randN(d + 1)
}
