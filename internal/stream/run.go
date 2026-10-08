package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

// Record is one native provider record on its way to the server.
type Record struct {
	Kind       string          // codex.notification, codex.serverRequest, claude.transcript, claude.hook
	Payload    json.RawMessage // the native JSON, unchanged
	ObservedAt time.Time
	Label      string // native event kind, for the status screen
	Preview    string // short text/tool preview, when the payload has one
}

// Ref names a source session: provider and its native ID.
type Ref struct {
	Provider string // "codex" or "claude"
	ID       string
}

func (r Ref) String() string { return r.Provider + ":" + r.ID }

// ParseRef parses "codex:<thread-id>" or "claude:<session-id>".
func ParseRef(s string) (Ref, error) {
	p, id, ok := strings.Cut(s, ":")
	if !ok || id == "" || (p != providerCodex && p != providerClaude) {
		return Ref{}, fmt.Errorf("session reference %q: want codex:<thread-id> or claude:<session-id>", s)
	}
	return Ref{Provider: p, ID: id}, nil
}

// Options configures one foreground stream.
type Options struct {
	Ref        Ref
	Server     string // the ACP endpoint, e.g. http://127.0.0.1:8787/acp
	Transcript string // Claude only: transcript path for a session started before hook setup
}

// Queue bounds: a stream whose server cannot keep up fails visibly.
const (
	queueRecords = 4096
	queueBytes   = 64 << 20
)

// finishTimeout bounds delivering the records already queued when the
// observed session ends by itself. (A variable so tests can shorten it.)
var finishTimeout = 15 * time.Second

// source captures one provider session. run attaches, reports progress in
// st, emits eligible native records and returns when ctx ends (nil) or the
// source fails.
type source interface {
	run(ctx context.Context, st *Status, emit func(Record)) error
}

// stream is one running foreground stream.
type stream struct {
	opts Options
	st   *Status

	mu       sync.Mutex
	inflight bool // a record is being sent
	queue    []Record
	queued   int64 // bytes in queue
	wake     chan struct{}
	failed   bool
	failOnce sync.Once
	fail     chan error // first fatal error: capture stops
}

// Run streams the selected session in the foreground until ctx ends (stop),
// the source ends, or delivery fails. It returns the error that ended it, or
// nil for a requested stop. ready, if set, is called once the status exists
// so a status screen can attach to it.
func Run(ctx context.Context, opts Options, ready func(*Status)) error {
	s := &stream{opts: opts, st: newStatus(opts.Ref.Provider, opts.Ref.ID), wake: make(chan struct{}, 1), fail: make(chan error, 1)}
	if ready != nil {
		ready(s.st)
	}
	err := s.run(ctx)
	s.st.update(func(st *View) {
		switch {
		case err != nil:
			st.Stream, st.LastError = StreamError, err.Error()
		default:
			st.Stream = StreamStopped
		}
		st.Pending = 0
	})
	return err
}

func (s *stream) run(ctx context.Context) error {
	// Claim the session first: one stream per session, reachable by
	// `stream stop` and (for Claude) by the hook command.
	ctl, err := listenControl(s.opts.Ref)
	if err != nil {
		return err
	}
	defer ctl.close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-ctl.stop:
			s.st.update(func(st *View) { st.StopReason = "stopped from another terminal" })
			cancel()
		case <-ctx.Done():
		}
	}()

	cwd, err := os.Getwd()
	if err != nil {
		cwd = "" // the source usually knows its own cwd; prepare fills it in
	}
	src, meta, err := s.prepare(ctx, ctl, &cwd)
	if err != nil {
		return err
	}
	s.st.update(func(st *View) { st.Cwd, st.Server, st.SourceVersion = cwd, s.opts.Server, meta.SourceVersion })
	if s.opts.Server == "" {
		return errors.New("no server: pass --server URL or set ENTIRE_STREAM_SERVER")
	}

	rem, err := dialRemote(ctx, s.opts.Server, meta, cwd)
	if err != nil {
		s.st.update(func(st *View) { st.ACP, st.ACPError = acpDisconnected, err.Error() })
		return err
	}
	defer func() {
		// Best effort and bounded: the server may be gone.
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		rem.close(cctx)
		cancel()
		s.st.update(func(st *View) {
			if st.ACP == "connected" {
				st.ACP = "closed"
			}
		})
	}()
	s.st.update(func(st *View) { st.RemoteID, st.Viewer, st.ACP = rem.sessID, rem.viewerURL(), "connected" })

	capCtx, stopCapture := context.WithCancel(ctx)
	defer stopCapture()
	// Sending has its own context: when the source ends by itself, capture is
	// over but the records it already queued are still delivered.
	sendCtx, stopSend := context.WithCancel(ctx)
	defer stopSend()
	sendDone := make(chan struct{})
	go func() { defer close(sendDone); s.sendLoop(sendCtx, rem) }()
	capDone := make(chan error, 1)
	go func() { capDone <- src.run(capCtx, s.st, s.emit) }()

	var result error
	select {
	case <-ctx.Done(): // Ctrl-C, the stop key, or `stream stop`
		s.st.update(func(st *View) {
			if st.StopReason == "" {
				st.StopReason = "stopped by the operator"
			}
		})
	case err := <-capDone:
		switch {
		case errors.Is(err, errSourceEnded):
			s.st.update(func(st *View) { st.StopReason = "the observed session ended; sending its final records" })
			result = s.finish(ctx, rem)
			if result == nil {
				s.st.update(func(st *View) { st.StopReason = "the observed session ended" })
			}
		case err == nil:
			result = errors.New("source: capture ended unexpectedly")
		default:
			result = fmt.Errorf("source: %w", err)
		}
		capDone <- nil // keep the later receive below from blocking
	case err := <-s.fail:
		result = err
	case err := <-rem.lost:
		s.st.update(func(st *View) { st.ACP, st.ACPError = acpDisconnected, err.Error() })
		result = err
	}
	// Stop capturing first; unsent records are discarded, never replayed.
	stopCapture()
	stopSend()
	s.discard()
	select {
	case <-capDone:
	case <-time.After(3 * time.Second):
	}
	<-sendDone
	return result
}

// finish waits, within finishTimeout, until every queued record has been
// accepted. Anything that prevents that — an upload failure, losing the
// server, the deadline, or the operator stopping meanwhile — leaves the
// stream incomplete; nothing is retried.
func (s *stream) finish(ctx context.Context, rem *remote) error {
	deadline := time.NewTimer(finishTimeout)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		s.mu.Lock()
		left, busy := len(s.queue), s.inflight
		s.mu.Unlock()
		if left == 0 && !busy {
			return nil
		}
		select {
		case err := <-s.fail:
			return err
		case err := <-rem.lost:
			s.st.update(func(st *View) { st.ACP, st.ACPError = acpDisconnected, err.Error() })
			return fmt.Errorf("%w; %d final record(s) not delivered", err, left)
		case <-ctx.Done():
			return fmt.Errorf("stopped before the session's final records were sent; %d record(s) not delivered, stream incomplete", left)
		case <-deadline.C:
			return fmt.Errorf("the session's final records were not delivered within %s (%d left); stream incomplete", finishTimeout, left)
		case <-tick.C:
		}
	}
}

// prepare resolves the source before anything remote is created.
func (s *stream) prepare(ctx context.Context, ctl *control, cwd *string) (source, streamMeta, error) {
	meta := streamMeta{Version: 1, Provider: s.opts.Ref.Provider, SourceSessionID: s.opts.Ref.ID, Boundary: "next-turn", ReadOnly: true}
	switch s.opts.Ref.Provider {
	case providerCodex:
		src, err := newCodexSource(ctx, s.opts.Ref.ID)
		if err != nil {
			return nil, meta, err
		}
		meta.SourceVersion = "app-server " + src.daemon.AppServerVersion
		if src.cwd != "" {
			*cwd = src.cwd
		}
		return src, meta, nil
	case providerClaude:
		src, err := newClaudeSource(s.opts.Ref.ID, s.opts.Transcript)
		if err != nil {
			return nil, meta, err
		}
		meta.SourceVersion = src.version
		src.hooks, src.hooksOver = ctl.hooks, ctl.over
		if src.cwd != "" {
			*cwd = src.cwd
		}
		return src, meta, nil
	}
	return nil, meta, fmt.Errorf("unknown provider %q", s.opts.Ref.Provider)
}

// emit queues a record without blocking capture. Overflow fails the stream.
func (s *stream) emit(r Record) {
	s.mu.Lock()
	if s.failed {
		s.mu.Unlock()
		return
	}
	if len(s.queue) >= queueRecords || s.queued+int64(len(r.Payload)) > queueBytes {
		n := len(s.queue)
		s.mu.Unlock()
		s.st.event("DROPPED", r.Label, "queue full")
		s.failWith(fmt.Errorf("local queue overflow (%d records pending): the server is not keeping up; stream incomplete", n))
		return
	}
	s.queue = append(s.queue, r)
	s.queued += int64(len(r.Payload))
	n := len(s.queue)
	s.mu.Unlock()
	s.st.update(func(st *View) { st.Pending = n })
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *stream) failWith(err error) {
	s.failOnce.Do(func() {
		s.mu.Lock()
		s.failed = true
		s.mu.Unlock()
		s.fail <- err
	})
}

// discard drops unsent records.
func (s *stream) discard() {
	s.mu.Lock()
	s.failed = true
	n := len(s.queue)
	s.queue, s.queued = nil, 0
	s.mu.Unlock()
	if n > 0 {
		s.st.event("DROPPED", "unsent", fmt.Sprintf("%d record(s) discarded at stop", n))
	}
	s.st.update(func(st *View) { st.Pending = 0 })
}

// sendLoop posts queued records in order. The first failure ends the
// stream; an uncertain one is reported as delivery unknown, not retried.
func (s *stream) sendLoop(ctx context.Context, rem *remote) {
	for {
		s.mu.Lock()
		if len(s.queue) == 0 || s.failed {
			s.mu.Unlock()
			select {
			case <-s.wake:
				continue
			case <-ctx.Done():
				return
			}
		}
		r := s.queue[0]
		s.queue = s.queue[1:]
		s.queued -= int64(len(r.Payload))
		pending := len(s.queue)
		s.inflight = true
		s.mu.Unlock()

		n, err := rem.send(ctx, r)
		if err != nil {
			// inflight stays set: finish must see the failure, not an
			// empty idle queue that looks delivered.
			if ctx.Err() != nil && !errors.Is(err, errDeliveryUnknown) {
				return
			}
			state := "ERROR"
			if errors.Is(err, errDeliveryUnknown) {
				state = "UNKNOWN"
			}
			s.st.update(func(st *View) { st.Failed++; st.Pending = pending })
			s.st.event(state, r.Label, err.Error())
			if ctx.Err() == nil {
				s.failWith(fmt.Errorf("upload failed (%s): %w", strings.ToLower(state), err))
			}
			return
		}
		s.mu.Lock()
		s.inflight = false
		s.mu.Unlock()
		s.st.update(func(st *View) {
			st.Sent++
			st.Bytes += int64(n)
			st.LastSend = time.Now()
			st.Pending = pending
		})
		s.st.event("SENT", r.Label, r.Preview)
	}
}
