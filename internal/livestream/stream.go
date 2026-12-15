package livestream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The server's 409 codes the client acts on, and the 413 one that gets its
// own message.
const (
	codeSeqGap           = "seq_gap"
	codeWrongCell        = "wrong_cell"
	codeSessionClosed    = "session_closed"
	codeStreamSuperseded = "stream_superseded"
	codeSessionTooLarge  = "session_too_large"
)

// tsLayout is RFC 3339 with milliseconds, as the server expects event ts.
const tsLayout = "2006-01-02T15:04:05.000Z07:00"

// errClosedByServer ends a stream as finished: the server already has its
// session.close.
var errClosedByServer = errors.New("session closed on the server")

// Stream is one session's stream. The source ends it: session.close is its
// last event, and the stream is finished once the server acks it.
type Stream struct {
	c         *Client
	sessionID string
	format    string // src.Format(), saved with the stream
	target    string // where the events go (targetOf), saved with the stream; "" until known
	version   string // the build that started the stream, saved with it
	src       Source

	ctx      context.Context // cancelled by Stop and by the client's failure
	cancel   context.CancelFunc
	flushReq chan *flushWaiter
	done     chan struct{}

	// Owned by the run goroutine.
	streamID    string    // replaced when the source changed
	lastSeq     int64     // seq of the last event taken from src
	lastAck     int64     // the server's last ack
	sent        int64     // highest seq in a POST since the last resend
	buf         []pending // taken from src, not acked yet, in seq order
	bufBytes    int
	closeSeq    int64 // seq of session.close once taken, else 0
	pos         int64 // the source's position after event lastAck (Event.Pos), saved as SourcePos
	idleSeq     int64 // the last seq when the source last had nothing more, else 0
	idlePos     int64 // the source's Position then
	waiters     []*flushWaiter
	fails       int       // failed attempts since the last 200
	retryAt     time.Time // non-zero: send again at this time, regardless of FlushDelay
	authRetried bool      // the last response was a 401 and the token was refreshed
	lastErr     error     // the last retry error; once done is closed, the stream's end
	reported    string    // the last retry error reported, to report each one once

	// The size state (tooLarge, nextWindow, giveUp). window and budget
	// describe the stream: set only by newStream (a resumed stream's
	// saved ones) and renew (a new stream's), saved with it.
	window int64 // the window's start (Windower.Window), 0 for none
	budget int64 // the budget the window was made with, 0 for a whole stream
	// counted is the last seq whose body grown counts, past the history
	// the stream began with: 0 until take first finds the source has
	// nothing more (the end of that history), then that seq, then each
	// later seq take takes, once (a resync retakes none). A stream resumed
	// after it gave up for size begins at its sizeEnd: what the source
	// had then is history. Only take moves it; renew resets it.
	counted int64
	// grown is the body bytes of the events after the history the stream
	// began with, up to counted: how far it went live. nextWindow takes a
	// refusal after a quarter of the budget of it for growth (a full
	// window again), before it for a window that didn't fit (halved).
	grown int64
	// sizeFails is the halvings in a row (tooLarge), for their backoff.
	sizeFails int
	// sizeEnd is, once the stream gave up for size (giveUp), the last seq
	// its source had then, saved with it, else 0. renew resets it.
	sizeEnd int64
}

// pending is one encoded event in the send buffer.
type pending struct {
	seq  int64
	data []byte
	at   time.Time // when it was taken from the source
	pos  int64     // its Event.Pos
}

// flushWaiter is one Flush call. target is the seq it waits for, -1 until
// the source has nothing more.
type flushWaiter struct {
	ctx    context.Context
	target int64
	ch     chan error // buffered; receives the result once
}

// wireEvent is an event as POSTed.
type wireEvent struct {
	Seq  int64           `json:"seq"`
	TS   string          `json:"ts"`
	Kind string          `json:"kind"`
	Turn int             `json:"turn,omitempty"`
	Body json.RawMessage `json:"body"`
}

// response is the part of the server's JSON answer the client reads.
type response struct {
	status     int
	ack        int64
	hasAck     bool
	code       string
	message    string
	retryAfter time.Duration // a 429's or 503's Retry-After; 0 without one
}

func newStream(c *Client, sessionID, format, target string, src Source, st streamState) *Stream {
	ctx, cancel := context.WithCancel(c.ctx)
	s := &Stream{
		c: c, sessionID: sessionID, streamID: st.streamID, format: format, target: target, src: src,
		version: st.version, ctx: ctx, cancel: cancel,
		flushReq: make(chan *flushWaiter),
		done:     make(chan struct{}),
		lastSeq:  st.lastAck, lastAck: st.lastAck, sent: st.lastAck, pos: st.pos,
		window: st.window, budget: st.budget, counted: st.sizeEnd, sizeEnd: st.sizeEnd,
	}
	return s
}

// Flush sends every event the source has now and waits until the server has
// acked them, or ctx ends. It returns nil once they are acked or the stream
// finished, and the stream's error if it stopped or failed first.
func (s *Stream) Flush(ctx context.Context) error {
	w := &flushWaiter{ctx: ctx, target: -1, ch: make(chan error, 1)}
	select {
	case s.flushReq <- w:
	case <-s.done:
		return s.lastErr
	case <-ctx.Done():
		return fmt.Errorf("flush live stream %s: %w", s.sessionID, ctx.Err())
	}
	select {
	case err := <-w.ch:
		return err
	case <-ctx.Done():
		return fmt.Errorf("flush live stream %s: %w", s.sessionID, ctx.Err())
	}
}

// Stop stops sending and leaves the stream open, so a later run resumes it.
// It aborts a POST in flight and returns once the stream's goroutine has
// exited. Stopping an ended stream does nothing.
func (s *Stream) Stop() {
	s.cancel()
	<-s.done
}

// Done is closed once the stream ended: session.close is acked (Flush then
// returns nil), the stream failed (Flush returns why), or Stop was called
// (ErrStopped).
func (s *Stream) Done() <-chan struct{} { return s.done }

func (s *Stream) run() {
	err := s.safeLoop()
	switch {
	case err == nil:
	case errors.Is(err, ErrStopped), errors.Is(err, ErrUnauthorized):
		// Stop is the caller's own doing; the client reported its failure.
	default:
		s.c.report("live stream %s stopped: %v", s.sessionID, err)
	}
	// The last ack's write may be pending (stateStore.put): it is written now.
	s.c.state.flush(s.sessionID, s.c.report)
	s.lastErr = err
	for _, w := range s.waiters {
		w.ch <- err
	}
	s.waiters = nil
	s.c.forget(s)
	s.cancel()
	close(s.done)
}

// safeLoop is loop with a panic in it turned into the stream's error, its
// stack reported. The likeliest place is the source's Next, where an agent's
// transcript is parsed. The stream stops, still open, and the next run
// resumes it from the last ack; the process, and the agent it runs, go on.
func (s *Stream) safeLoop() (err error) {
	defer func() {
		if r := recover(); r != nil {
			s.c.report("live stream %s: panic: %v\n%s", s.sessionID, r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return s.loop()
}

// loop takes events from the source and sends them until the stream ends.
// It returns nil when session.close is acked.
func (s *Stream) loop() error {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if err := s.take(); err != nil {
			return err
		}
		s.resolveWaiters()
		if s.closeSeq > 0 && s.lastAck >= s.closeSeq {
			return nil
		}
		wait, now := s.nextSend(time.Now())
		if now {
			if err := s.send(); err != nil {
				if errors.Is(err, errClosedByServer) {
					return nil
				}
				return err
			}
			continue
		}
		var timeout <-chan time.Time
		if wait > 0 {
			timer.Reset(wait)
			timeout = timer.C
		}
		var ready <-chan struct{}
		if !s.full() && s.closeSeq == 0 {
			ready = s.src.Ready()
		}
		select {
		case <-s.ctx.Done():
			return s.stopErr()
		case <-timeout:
		case <-ready:
		case w := <-s.flushReq:
			s.waiters = append(s.waiters, w)
		}
		timer.Stop()
	}
}

// stopErr is why the stream's context ended.
func (s *Stream) stopErr() error {
	if err := context.Cause(s.c.ctx); err != nil {
		return fmt.Errorf("live stream %s: %w", s.sessionID, err)
	}
	return ErrStopped
}

// full reports whether the buffer holds enough to send right away; the
// stream takes no more from the source until it drains.
func (s *Stream) full() bool {
	return len(s.buf) >= maxBatchEvents || s.bufBytes >= flushBytes
}

// take moves the source's available events into the buffer, numbering them.
func (s *Stream) take() error {
	for !s.full() && s.closeSeq == 0 {
		e, ok, err := s.src.Next()
		if err != nil {
			if errors.Is(err, ErrSourceChanged) && s.lastSeq > 0 {
				if err := s.restart(err); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("read events: %w", err)
		}
		if !ok {
			if s.counted == 0 {
				s.counted = s.lastSeq // the history's end
			}
			s.setTargets(s.lastSeq)
			s.idled()
			return nil
		}
		seq := s.lastSeq + 1
		if s.counted > 0 && seq > s.counted {
			s.grown += int64(len(e.Body))
			s.counted = seq
		}
		now := time.Now()
		ts := e.TS
		if ts.IsZero() {
			ts = now
		}
		data, err := json.Marshal(wireEvent{Seq: seq, TS: ts.UTC().Format(tsLayout), Kind: e.Kind, Turn: e.Turn, Body: e.Body})
		if err != nil {
			return fmt.Errorf("encode event %d (%s): %w", seq, e.Kind, err)
		}
		s.buf = append(s.buf, pending{seq: seq, data: data, at: now, pos: e.Pos})
		s.bufBytes += len(data)
		s.lastSeq = seq
		if e.Kind == kindClose {
			s.closeSeq = seq
			s.setTargets(seq)
		}
	}
	return nil
}

// idled notes, the source having nothing more, how far into its input the
// events up to lastSeq cover (Positioner): once they are acked, input past
// the last event (lines that produced none) counts as sent too. When they
// are acked already, the state is saved with it (within saveEvery).
func (s *Stream) idled() {
	p := position(s.src)
	if p == 0 {
		return
	}
	s.idleSeq, s.idlePos = s.lastSeq, p
	if s.lastAck == s.lastSeq && p != s.pos {
		s.pos = p
		s.save(false, false, 0) // take stops at session.close: not closed here
	}
}

// setTargets gives the waiting Flush calls their target: everything the
// source has had up to now.
func (s *Stream) setTargets(seq int64) {
	for _, w := range s.waiters {
		if w.target < 0 {
			w.target = seq
		}
	}
}

// resolveWaiters answers the Flush calls whose events are acked and drops
// those whose context ended.
func (s *Stream) resolveWaiters() {
	kept := s.waiters[:0]
	for _, w := range s.waiters {
		switch {
		case w.ctx.Err() != nil:
		case w.target >= 0 && s.lastAck >= w.target:
			w.ch <- nil
		default:
			kept = append(kept, w)
		}
	}
	clear(s.waiters[len(kept):])
	s.waiters = kept
}

// nextSend decides whether to POST now, or how long to wait before it.
// A zero wait with send false means: wait for the source or a Flush.
func (s *Stream) nextSend(now time.Time) (wait time.Duration, send bool) {
	if len(s.buf) == 0 {
		return 0, false
	}
	if !s.retryAt.IsZero() {
		if d := s.retryAt.Sub(now); d > 0 {
			return d, false
		}
		return 0, true
	}
	if len(s.waiters) > 0 || s.full() {
		return 0, true
	}
	if d := s.buf[0].at.Add(s.c.cfg.FlushDelay).Sub(now); d > 0 {
		return d, false
	}
	return 0, true
}

// batch returns the body of the next POST, from the front of the buffer,
// within the server's limits (one oversized event goes alone), and its last
// seq.
func (s *Stream) batch() (body []byte, last int64) {
	const prefix, suffix = `{"events":[`, `]}`
	size := len(prefix) + len(suffix)
	n := 0
	for n < len(s.buf) && n < maxBatchEvents {
		add := len(s.buf[n].data) + 1
		if n > 0 && size+add > maxBatchBytes {
			break
		}
		size += add
		n++
	}
	b := make([]byte, 0, size)
	b = append(b, prefix...)
	for i, p := range s.buf[:n] {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, p.data...)
	}
	b = append(b, suffix...)
	return b, s.buf[n-1].seq
}

// send POSTs the next batch and acts on the response. It returns an error
// only when the stream must end.
func (s *Stream) send() error {
	body, last := s.batch()
	s.sent = max(s.sent, last)
	res, err := s.post(body)
	if err != nil {
		if s.ctx.Err() != nil {
			return s.stopErr()
		}
		s.retry(err, false)
		return nil
	}
	if res.status != http.StatusUnauthorized {
		s.authRetried = false
	}
	switch {
	case res.status == http.StatusOK:
		if !res.hasAck {
			s.retry(errors.New("server answered 200 without an ack"), false)
			return nil
		}
		return s.acked(res.ack, last)
	case res.status == http.StatusUnauthorized:
		if s.authRetried {
			s.c.unauthorized()
			return ErrUnauthorized
		}
		s.authRetried = true
		if err := s.c.cfg.Credentials.RefreshToken(s.ctx); err != nil {
			s.retry(fmt.Errorf("refresh token after 401: %w", err), false)
			return nil
		}
		s.retry(errors.New("server refused the token (401); refreshed it"), true)
	case res.status == http.StatusConflict && res.code == codeWrongCell:
		if err := s.c.cfg.Credentials.RefreshTarget(s.ctx); err != nil {
			s.retry(fmt.Errorf("refresh target after wrong_cell: %w", err), false)
			return nil
		}
		s.retry(errors.New("repo moved to another cell (wrong_cell); refreshed the target"), true)
	case res.status == http.StatusConflict && res.code == codeSeqGap:
		if err := s.resync(res.ack); err != nil {
			return err
		}
		s.retry(fmt.Errorf("server has events up to %d (seq_gap); resending from %d", res.ack, res.ack+1), true)
	case res.status == http.StatusConflict && res.code == codeSessionClosed:
		ack := s.lastAck
		if res.hasAck {
			ack = res.ack
		}
		if s.closeSeq == 0 || s.closeSeq > ack {
			// The close the server has is not this run's: an earlier run's
			// session.close was stored but its ack lost, and the session
			// went on (claude --resume). Its new events need a new stream.
			return s.restart(errors.New("the server closed this stream with an earlier run's session.close"))
		}
		s.c.report("live stream %s: the server already closed this session", s.sessionID)
		s.ackPos(ack)
		s.lastAck = ack
		s.save(true, true, 0)
		return errClosedByServer
	case res.status == http.StatusRequestEntityTooLarge && res.code == codeSessionTooLarge:
		return s.tooLarge(&ServerError{StatusCode: res.status, Code: res.code, Message: res.message})
	case res.status == http.StatusTooManyRequests || res.status >= http.StatusInternalServerError:
		s.retryAfter(&ServerError{StatusCode: res.status, Code: res.code, Message: res.message}, res.retryAfter)
	default:
		return &ServerError{StatusCode: res.status, Code: res.code, Message: res.message}
	}
	return nil
}

// retry schedules the next attempt after err: with backoff, or right away
// when soon is set and this is the first failure in a row.
func (s *Stream) retry(err error, soon bool) {
	s.fails++
	delay := time.Duration(0)
	if !soon || s.fails > 1 {
		delay = s.c.retryDelay(s.fails, 0)
	}
	s.schedule(err, delay)
}

// retryAfter schedules the next attempt after err with backoff, and no
// sooner than after, the server's Retry-After (0: none).
func (s *Stream) retryAfter(err error, after time.Duration) {
	s.fails++
	s.schedule(err, s.c.retryDelay(s.fails, after))
}

// schedule sets the next attempt delay from now after err, and reports err
// unless it was the last one reported.
func (s *Stream) schedule(err error, delay time.Duration) {
	s.retryAt = time.Now().Add(delay)
	s.lastErr = err
	if msg := err.Error(); msg != s.reported {
		s.reported = msg
		s.c.report("live stream %s: %s; retrying", s.sessionID, msg)
	}
}

// acked applies a 200's ack for a POST that ended at seq last.
func (s *Stream) acked(ack, last int64) error {
	if ack < last || ack > s.lastSeq {
		// The server has fewer events than it was just sent, or more than
		// were taken: produce them again from where it is. As for a
		// seq_gap, at once the first time, with backoff when it repeats.
		if err := s.resync(ack); err != nil {
			return err
		}
		s.retry(fmt.Errorf("server acked up to %d after events up to %d; resending from %d", ack, last, ack+1), true)
		return nil
	}
	if s.fails > 0 && s.reported != "" {
		s.c.report("live stream %s: delivering again", s.sessionID)
	}
	s.fails, s.retryAt, s.lastErr, s.reported = 0, time.Time{}, nil, ""
	s.ackPos(ack)
	n, bytes := 0, 0
	for n < len(s.buf) && s.buf[n].seq <= ack {
		bytes += len(s.buf[n].data)
		n++
	}
	if ack != s.lastAck {
		s.lastAck = ack
		closed := s.closeSeq > 0 && ack >= s.closeSeq
		s.save(closed, closed, int64(bytes))
	}
	s.bufBytes -= bytes
	clear(s.buf[:n])
	s.buf = s.buf[n:]
	if len(s.buf) == 0 {
		s.buf = nil // let the backing array go
	}
	return nil
}

// ackPos moves pos to where the events up to ack cover the source's input:
// the last of them that tells its Pos, or the source's Position when it had
// nothing more after event ack (idled).
func (s *Stream) ackPos(ack int64) {
	for _, p := range s.buf {
		if p.seq > ack {
			break
		}
		if p.pos != 0 {
			s.pos = p.pos
		}
	}
	if s.idleSeq > 0 && ack == s.idleSeq {
		s.pos = s.idlePos
	}
}

// resync drops the buffer and positions the source after ack, the server's
// last stored seq; the buffer is a cache, so nothing is lost.
func (s *Stream) resync(ack int64) error {
	ack = max(ack, 0)
	s.buf, s.bufBytes = nil, 0
	s.lastSeq, s.lastAck, s.sent = ack, ack, ack
	s.idleSeq, s.idlePos = 0, 0
	if s.closeSeq > ack {
		s.closeSeq = 0
	}
	s.save(s.closeSeq > 0, true, 0)
	if err := s.src.ResetTo(ack + 1); err != nil {
		if errors.Is(err, ErrSourceChanged) && ack > 0 {
			return s.restart(err)
		}
		return fmt.Errorf("read events again from %d: %w", ack+1, err)
	}
	if p := position(s.src); p != s.pos { // after event ack, as rereading left it
		s.pos = p
		s.save(s.closeSeq > 0, false, 0)
	}
	return nil
}

// restart replaces the stream with a new one from seq 1 after the source
// reported cause (ErrSourceChanged): the source cannot produce the events
// the old stream has, so the server replaces them with the new stream's.
func (s *Stream) restart(cause error) error {
	s.c.report("live stream %s: %v; starting a new stream", s.sessionID, cause)
	return s.renew(0)
}

// tooLarge acts on a session_too_large refusal: a Windower's session starts
// again on a new stream with a window (nextWindow), the stream stops
// otherwise. A window that can't be chosen for a change to the source
// (ErrSourceChanged) is tried again later, with backoff, from the old
// stream: it is no halving.
func (s *Stream) tooLarge(refused *ServerError) error {
	budget, halved, ok := s.nextWindow()
	if !ok {
		return s.giveUp(refused)
	}
	if err := s.renew(budget); err != nil {
		if !errors.Is(err, ErrSourceChanged) {
			return err
		}
		if err := s.resync(s.lastAck); err != nil {
			return err
		}
		s.retry(fmt.Errorf("refused as too large (%s), and the window could not be chosen: %w", codeSessionTooLarge, err), false)
		return nil
	}
	if halved {
		// Back to back: with the retry backoff, as other refusals.
		s.sizeFails++
		s.retryAt = time.Now().Add(s.c.retryDelay(s.sizeFails, 0))
	} else {
		s.sizeFails = 0
	}
	if s.window == 0 {
		// The source reports a window that leaves history out; this one
		// left none out.
		s.c.report("live stream %s: refused as too large (%s); starting a new stream with the whole session, within %s",
			s.sessionID, codeSessionTooLarge, sizeText(budget))
	}
	return nil
}

// giveUp is the stream's end when the session is too large even for its
// last window, or its source can't window. A Windower's stream saves where
// its source ended (sizeEnd), so that the next run, resuming it, gives up
// again at once unless the session grew past it.
func (s *Stream) giveUp(refused *ServerError) error {
	if _, ok := s.src.(Windower); !ok {
		return refused
	}
	end := s.lastSeq
	for {
		_, ok, err := s.src.Next()
		if err != nil || !ok {
			break
		}
		end++
	}
	s.sizeEnd = end
	s.save(false, true, 0)
	const next = "the next run tries again once the session has grown"
	if s.window > 0 {
		return fmt.Errorf("%w (refused with only its latest %s too; %s)", refused, sizeText(s.budget), next)
	}
	return fmt.Errorf("%w (refused whole, within %s too; %s)", refused, sizeText(s.budget), next)
}

// nextWindow is the budget of the window a stream refused for size
// (session_too_large) starts again with: the full budget for a whole
// stream, or one that went live past the history it began with by a
// quarter of its budget or more (its window fitted; the session grew);
// else its window didn't fit, and is halved (halved), maxHalvings times at
// most. ok is false when the stream stops instead: its source can't
// window, or the last halving was refused too.
func (s *Stream) nextWindow() (budget int64, halved, ok bool) {
	if _, ok := s.src.(Windower); !ok {
		return 0, false, false
	}
	full := s.c.cfg.WindowBudget
	if s.budget == 0 || (s.counted > 0 && s.grown >= s.budget/4) {
		return full, false, true
	}
	if s.budget <= full>>maxHalvings {
		return 0, false, false
	}
	return s.budget / 2, true, true
}

// renew replaces the stream with a new one from seq 1: whole with budget
// 0, else its history windowed to budget bytes when the source is a
// Windower.
func (s *Stream) renew(budget int64) error {
	st, err := s.c.startNew(s.sessionID, s.format, s.target, s.streamID, s.src, budget)
	if err != nil {
		return err
	}
	s.streamID, s.version = st.streamID, st.version
	s.window, s.budget = st.window, st.budget
	s.counted, s.grown, s.sizeEnd = 0, 0, 0
	s.buf, s.bufBytes = nil, 0
	s.lastSeq, s.lastAck, s.sent, s.closeSeq = 0, 0, 0, 0
	s.pos, s.idleSeq, s.idlePos = 0, 0, 0
	s.fails, s.retryAt = 0, time.Time{}
	for _, w := range s.waiters {
		w.target = -1 // what they wait for is numbered anew
	}
	return nil
}

// save saves the stream's state: its stream, last seq and ack, how far
// into its input the acked events cover, and whether the server has its
// session.close; acked is the event bytes the ack that calls it newly
// covers. The file is written at once when now is set or the acked bytes
// not yet written reach saveBytes, else within saveEvery (stateStore.put).
func (s *Stream) save(closed, now bool, acked int64) {
	pos := s.pos // a copy: the entry may be written later (put)
	s.c.state.put(s.sessionID, stateEntry{
		StreamID: s.streamID, LastSeq: s.lastSeq, LastAck: s.lastAck, Format: savedFormat(s.format, s.window), Target: s.target, Version: s.version, Closed: closed,
		SourcePos: &pos, Window: s.window, Budget: s.budget, SizeEnd: s.sizeEnd,
	}, now, acked, s.c.report)
}

// post sends one batch and reads the server's answer.
func (s *Stream) post(body []byte) (response, error) {
	creds := s.c.cfg.Credentials
	token, err := creds.Token(s.ctx)
	if err != nil {
		return response{}, fmt.Errorf("get token: %w", err)
	}
	apiURL, repoID, err := creds.Target(s.ctx)
	if err != nil {
		return response{}, fmt.Errorf("get repo target: %w", err)
	}
	// The next save records where the events go now (the first known
	// target, or the one a wrong_cell refresh moved to).
	s.target = targetOf(apiURL, repoID)
	u := strings.TrimRight(apiURL, "/") + "/api/v0/repos/" + url.PathEscape(repoID) +
		"/stream/sessions/" + url.PathEscape(s.sessionID) + "/streams/" + s.streamID + "/events"
	ctx, cancel := context.WithTimeout(s.ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return response{}, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := s.c.http.Do(req)
	if err != nil {
		return response{}, fmt.Errorf("send events: %w", err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes))
	if err != nil {
		return response{}, fmt.Errorf("read response (%d): %w", res.StatusCode, err)
	}
	r := parseResponse(res.StatusCode, data)
	if r.status == http.StatusTooManyRequests || r.status == http.StatusServiceUnavailable {
		r.retryAfter = parseRetryAfter(res.Header.Get("Retry-After"), time.Now())
	}
	return r, nil
}

// parseRetryAfter is the delay a Retry-After header asks for, in seconds or
// as an HTTP date, up to maxRetryAfter; 0 when it is missing, unreadable
// or already past.
func parseRetryAfter(h string, now time.Time) time.Duration {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(h, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(min(secs, int64(maxRetryAfter/time.Second))) * time.Second
	}
	if t, err := http.ParseTime(h); err == nil {
		return min(max(t.Sub(now), 0), maxRetryAfter)
	}
	return 0
}

// parseResponse reads the ack and error code of a response, leniently: an
// unreadable body leaves them unset and keeps its start as the message.
func parseResponse(status int, data []byte) response {
	var v struct {
		Ack     *int64 `json:"ack"`
		Code    string `json:"code"`
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	r := response{status: status}
	if json.Unmarshal(data, &v) != nil {
		r.message = strings.TrimSpace(cutText(string(data), maxMessageBytes))
		return r
	}
	if v.Ack != nil {
		r.ack, r.hasAck = *v.Ack, true
	}
	r.code = v.Code
	r.message = v.Message
	if r.message == "" && v.Error != v.Code {
		r.message = v.Error
	}
	r.message = cutText(r.message, maxMessageBytes)
	return r
}

// sizeText is n bytes in MiB when it is a whole number of them.
func sizeText(n int64) string {
	if n >= 1<<20 && n%(1<<20) == 0 {
		return fmt.Sprintf("%d MiB", n>>20)
	}
	return fmt.Sprintf("%d bytes", n)
}

// maxMessageBytes bounds the server's message kept in a refusal.
const maxMessageBytes = 200

// cutText is s cut to at most n bytes, at a UTF-8 boundary.
func cutText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	i := n
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}
