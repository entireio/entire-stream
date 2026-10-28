package codex

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const (
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second
	// unsubscribeTimeout bounds the unsubscribe after ctx was cancelled.
	unsubscribeTimeout = 2 * time.Second
	// maxHeld bounds the bytes of this thread's notifications held while
	// its history is read, well above the line limit (64 MiB) so one large
	// item fits. With the connection's queue (queueLimit, 256 MiB), what
	// the daemon sent and Follow hasn't logged stays under 384 MiB.
	maxHeld = 128 << 20
)

// followTiming is Follow's timing; tests shorten it.
type followTiming struct {
	discover     discoverTiming
	retry        time.Duration // between subscribe attempts, and loaded-list checks
	readyLimit   time.Duration // how long a thread may take to become subscribable
	flush        time.Duration // delta coalescing and the debounced Changed
	endQuiet     time.Duration // quiet needed after end before ending the session
	endSettleMax time.Duration // that wait's bound
	historyWait  time.Duration // after end, how long the history may still take
	maxLine      int           // the log's line limit (0: maxLogLine)
}

var defaultFollowTiming = followTiming{
	discover:     defaultDiscoverTiming,
	retry:        500 * time.Millisecond,
	readyLimit:   10 * time.Minute,
	flush:        250 * time.Millisecond,
	endQuiet:     750 * time.Millisecond,
	endSettleMax: 5 * time.Second,
	historyWait:  30 * time.Second,
}

// Follow streams session s (from Expect, or Locate) on sessions until ctx
// ends or the session ends. The caller holds the checkout's stream state
// lock (streamcmd's startStreaming takes it), so Follow is the only writer
// of the session's log.
//
//  1. A new session's thread is discovered (from Expect's connection); an
//     attached or resumed one is known.
//  2. It is subscribed (thread/resume) only while it is in the loaded list,
//     retried while the daemon has no rollout for it yet, for at most 10
//     minutes. The stream starts then. The thread's notifications are held
//     from the subscribe request on.
//  3. Its history (thread/turns/list) is logged, every item not already
//     logged completed, then the held and live notifications: items as
//     received (dropping those already logged completed), agent text and
//     command output deltas coalesced per item and written every 250 ms or
//     at the item's completion, model changes. Each append calls the
//     stream's Changed, debounced to 250 ms.
//
// When end closes (Codex exited), or the thread closes (thread/closed: handled,
// but a real daemon was seen not to send it when an attached thread's UI
// quits, so an attach, which has no end, ends only with ctx), Follow waits for
// the daemon to be quiet for 750 ms (at most 5 s), ends the session, flushes it
// within Config.FinalFlush, unsubscribes, stops it and returns nil; end
// before the stream started reports that nothing was streamed. When ctx
// ends, Follow unsubscribes and stops the stream without ending it, and
// returns nil. A lost connection, the 10-minute limit or a request failing
// for good is reported, stops the stream without ending it, and is
// returned. A nil end never closes.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	return followWith(ctx, cfg, s, sessions, end, defaultFollowTiming)
}

func followWith(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}, t followTiming) error {
	// Follow owns s's connection from here: it is closed on every return.
	if err := checkConfig(cfg); err != nil {
		s.Close()
		return err
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	if ctx.Err() != nil { // cancelled already: as a cancel later, nil
		s.Close()
		return nil
	}
	c := s.conn
	if c == nil {
		if s.socket == "" || s.ID == "" {
			return errors.New("codex: Follow needs a session from Expect or Locate")
		}
		var err error
		if c, err = dial(ctx, s.socket); err != nil {
			err = fmt.Errorf("codex: %w", err)
			cfg.report(err.Error())
			return err
		}
	}
	defer c.close()
	s.conn = c

	var disc *discovery
	if s.ID == "" {
		cfg.report("Waiting for Codex to start its session")
		th, d, err := discoverWith(ctx, cfg, &s, end, t.discover)
		switch {
		case errors.Is(err, errEnded):
			cfg.report("Codex exited before its session started; nothing was streamed.")
			return nil
		case ctx.Err() != nil:
			return nil
		case err != nil:
			err = fmt.Errorf("codex: %w", err)
			cfg.report(err.Error())
			return err
		}
		s.ID, s.CWD, s.Model, disc = th.ID, th.CWD, th.Model, d
	}
	maxLine := t.maxLine
	if maxLine <= 0 {
		maxLine = maxLogLine
	}
	log, err := openLogLimit(cfg.Repo, s.ID, maxLine)
	if err != nil {
		err = fmt.Errorf("codex: %w", err)
		cfg.report(err.Error())
		return err
	}
	defer func() { _ = log.close() }()

	f := &follower{
		ctx: ctx, cfg: cfg, t: t, starter: sessions, c: c, id: s.ID, log: log, disc: disc,
		pending: map[string]*pendingDelta{}, reported: map[string]bool{},
		model: log.lastModel(), // a rerun doesn't log the same model again
	}
	defer f.stop()
	defer func() {
		if f.unread > 1 {
			f.cfg.report(fmt.Sprintf("Codex session %s: %d items couldn't be read and aren't shown", f.id, f.unread))
		}
	}()
	if err := f.logModel(s.Model); err != nil {
		return f.fail(err)
	}
	return f.loop(end)
}

// follower is Follow's state, owned by its loop goroutine.
type follower struct {
	ctx     context.Context
	cfg     Config
	t       followTiming
	starter Starter
	c       *conn
	id      string
	log     *threadLog
	disc    *discovery // a new session's, judging later threads; nil otherwise

	sess       sessionsource.Session // nil until subscribed
	model      string                // the last model logged
	subscribed bool
	historyIn  bool           // the history is logged: notifications are applied, not held
	held       []notification // this thread's notifications while the history is read
	heldBytes  int
	pending    map[string]*pendingDelta // coalesced deltas by op and item
	order      []string                 // pending's keys, first seen first
	dirty      bool                     // appended since the last Changed
	closed     bool                     // thread/closed arrived
	unread     int                      // completed items the CLI's mapping can't read
	reported   map[string]bool
	// endAt, endBy: the session is ending; quiet until endAt, at most
	// until endBy. endStart is when it began to end.
	endAt, endBy, endStart time.Time
	// historyBy: the end settled before the history was in; it is awaited
	// until then.
	historyBy time.Time
}

// pendingDelta is the deltas of one item not written yet.
type pendingDelta struct {
	op, itemID string
	text       strings.Builder
}

// helperResult is what the helper goroutine sends the loop.
type helperResult struct {
	subscribed bool
	model      string
	turns      []Turn
	historyIn  bool
	err        error
}

func (f *follower) loop(end <-chan struct{}) error {
	results := make(chan helperResult)
	hctx, stopHelper := context.WithCancel(f.ctx)
	helperDone := make(chan struct{})
	defer func() { stopHelper(); <-helperDone }()
	go func() {
		defer close(helperDone)
		f.helper(hctx, results)
	}()

	tick := time.NewTicker(f.t.flush)
	defer tick.Stop()
	settle := time.NewTimer(time.Hour)
	settle.Stop()
	defer settle.Stop()
	for {
		var due <-chan time.Time
		if next := cmp.Or(f.endAt, f.historyBy); !next.IsZero() {
			settle.Reset(time.Until(next))
			due = settle.C
		}
		select {
		case <-f.ctx.Done():
			return f.cancelled()
		case <-end:
			end = nil
			if f.sess == nil {
				f.unsubscribe()
				f.cfg.report("Codex exited before its session could be followed; nothing was streamed.")
				return nil
			}
			f.ending(time.Now())
		case <-f.c.done():
			return f.fail(fmt.Errorf("lost the connection to Codex's daemon: %w", f.c.err()))
		case <-f.c.notified():
			for _, n := range f.c.notifications() {
				if err := f.notification(n); err != nil {
					return f.fail(err)
				}
			}
			if !f.endAt.IsZero() {
				f.ending(time.Now()) // still busy: push the end back
			}
			f.checkClosed()
		case r := <-results:
			if f.ctx.Err() != nil { // cancelled: a result racing ctx
				f.subscribed = f.subscribed || r.subscribed
				return f.cancelled()
			}
			if err := f.result(r); err != nil {
				return f.fail(err)
			}
			if r.historyIn && !f.historyBy.IsZero() {
				return f.finish() // the end was waiting for the history
			}
			f.checkClosed()
		case <-tick.C:
			if err := f.flushDeltas(); err != nil {
				return f.fail(err)
			}
			f.changed()
		case <-due:
			now := time.Now()
			if !f.endAt.IsZero() {
				f.endAt = time.Time{}
				if f.historyIn {
					return f.finish()
				}
				// Never end before the history is in: wait for it.
				f.historyBy = f.endStart.Add(f.t.historyWait)
				continue
			}
			if !f.historyBy.IsZero() && !now.Before(f.historyBy) {
				return f.fail(fmt.Errorf("Codex exited, but the session's history wasn't read within %v; not ending its stream (the next run catches up)", f.t.historyWait)) //nolint:staticcheck // Codex is a name
			}
		}
	}
}

// checkClosed starts the end once thread/closed arrived and the stream
// runs.
func (f *follower) checkClosed() {
	if f.closed && f.sess != nil && f.endAt.IsZero() && f.historyBy.IsZero() {
		f.ending(time.Now())
	}
}

// cancelled is the ctx path: the last deltas written, unsubscribed with a
// fresh context, the stream stopped (deferred) without ending; nil.
func (f *follower) cancelled() error {
	if err := f.flushDeltas(); err != nil {
		f.cfg.report("codex: " + err.Error())
	}
	f.unsubscribe()
	return nil
}

// ending starts or pushes back the end's settling: endQuiet from now, at
// most endSettleMax from the first call.
func (f *follower) ending(now time.Time) {
	if f.endBy.IsZero() {
		f.endStart, f.endBy = now, now.Add(f.t.endSettleMax)
	}
	f.endAt = now.Add(f.t.endQuiet)
	if f.endAt.After(f.endBy) {
		f.endAt = f.endBy
	}
}

// helper does the blocking work, each request bounded by rpcTimeout:
// waiting until the thread is loaded and subscribable, subscribing, then
// reading the history a page at a time.
func (f *follower) helper(ctx context.Context, results chan<- helperResult) {
	send := func(r helperResult) bool {
		select {
		case results <- r:
			return true
		case <-ctx.Done():
			return false
		}
	}
	model, err := f.subscribeWhenReady(ctx)
	if err != nil {
		send(helperResult{err: err})
		return
	}
	if !send(helperResult{subscribed: true, model: model}) {
		return
	}
	cursor := ""
	for range maxPages {
		rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		turns, next, err := turnsPage(rctx, f.c, f.id, cursor)
		cancel()
		if err != nil {
			send(helperResult{err: fmt.Errorf("read the session's history: %w", err)})
			return
		}
		if !send(helperResult{turns: turns}) {
			return
		}
		if next == "" {
			break
		}
		cursor = next
	}
	send(helperResult{historyIn: true})
}

// subscribeWhenReady subscribes once the thread is loaded and the daemon
// has its rollout, for at most readyLimit. It never subscribes a thread
// that isn't loaded (that would load it).
func (f *follower) subscribeWhenReady(ctx context.Context) (string, error) {
	deadline := time.Now().Add(f.t.readyLimit)
	waiting := ""
	for {
		rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		ids, err := loadedThreads(rctx, f.c)
		cancel()
		switch {
		case err != nil && !retryable(ctx, err):
			return "", err
		case err == nil && slices.Contains(ids, f.id):
			rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
			model, err := subscribe(rctx, f.c, f.id)
			cancel()
			if err == nil {
				return model, nil
			}
			if !retryable(ctx, err) {
				return "", err
			}
			waiting = "Codex hasn't saved the session's first turn yet"
		case err == nil:
			waiting = "the session isn't open in Codex"
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("Codex session %s could not be followed within %v (%s)", f.id, f.t.readyLimit, waiting) //nolint:staticcheck // Codex is a name
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("subscribe: %w", ctx.Err())
		case <-time.After(f.t.retry):
		}
	}
}

// retryable reports whether a request may succeed later: it timed out
// (while ctx goes on), or the daemon has no rollout for the thread yet.
func retryable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if daemonError(err, "no rollout found") {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// result applies a helper result.
func (f *follower) result(r helperResult) error {
	switch {
	case r.err != nil:
		return r.err
	case r.subscribed:
		f.subscribed = true
		if err := f.logModel(r.model); err != nil {
			return err
		}
		return f.start()
	case r.historyIn:
		f.historyIn = true
		held := f.held
		f.held, f.heldBytes = nil, 0
		for _, n := range held {
			if err := f.apply(n); err != nil {
				return err
			}
		}
	default:
		for _, turn := range r.turns {
			if err := f.history(turn); err != nil {
				return err
			}
		}
	}
	return nil
}

// history logs a turn's items not already logged completed, timed at the
// turn's completion (its start while it is open).
func (f *follower) history(turn Turn) error {
	at := turn.CompletedAt
	if at == 0 || turn.Status == statusInProgress {
		at = turn.StartedAt
	}
	for _, raw := range turn.Items {
		var item itemHead
		if json.Unmarshal(raw, &item) != nil || item.ID == "" {
			f.unreadable()
			continue
		}
		if f.log.completed(item.ID) {
			continue
		}
		e := logEntry{Op: opHistory, TurnID: turn.ID, TurnStatus: turn.Status, At: formatTime(time.Unix(at, 0)), Item: raw}
		if itemCompleted(e) {
			f.checkReadable(map[string]any{"item": raw, "turnId": turn.ID})
		}
		if err := f.append(e, item.ID); err != nil {
			return err
		}
	}
	return nil
}

// notification handles one notification: discovery's later threads, the
// thread closing, and this thread's notifications (held while the history
// is read).
func (f *follower) notification(n notification) error {
	switch n.Method {
	case methodThreadStarted:
		if th, ok := startedThread(n); ok && f.disc != nil {
			f.disc.consider(th, n.at)
		}
		return nil
	case "thread/closed":
		if threadOf(n) == f.id {
			f.closed = true
		}
		return nil
	}
	if threadOf(n) != f.id {
		return nil
	}
	if !f.historyIn {
		f.heldBytes += len(n.Params)
		if f.heldBytes > maxHeld {
			return errors.New("the session's notifications outgrew the buffer while its history was read")
		}
		f.held = append(f.held, n)
		return nil
	}
	return f.apply(n)
}

// apply logs one of this thread's notifications.
func (f *follower) apply(n notification) error {
	switch n.Method {
	case methodItemStarted, methodItemCompleted:
		id := entryItemID(logEntry{Op: opItem, Params: n.Params})
		if id == "" && n.Method == methodItemCompleted {
			f.unreadable()
		}
		if id == "" || f.log.completed(id) {
			return nil
		}
		if n.Method == methodItemCompleted {
			f.checkReadable(n.Params)
			if err := f.flushItem(id); err != nil {
				return err
			}
		}
		return f.append(logEntry{Op: opItem, Method: n.Method, Params: n.Params}, id)
	case "item/agentMessage/delta":
		f.delta(opText, n.Params)
	case "item/commandExecution/outputDelta":
		f.delta(opOutput, n.Params)
	case "thread/settings/updated":
		return f.logModel(settingsModel(n.Params))
	case "thread/tokenUsage/updated":
		return f.usage(n.Params)
	}
	return nil
}

// usage logs a token usage update, after the deltas written so far (it
// closes a model call, which they belong to). An update repeating the last
// logged total is dropped (a rerun, or a repeat); one whose total went down
// is reported once, and logged: the adapter then stops usage, as the stored
// path does.
func (f *follower) usage(params json.RawMessage) error {
	var p struct {
		TurnID     string `json:"turnId"`
		TokenUsage struct {
			Total json.RawMessage `json:"total"`
			Last  json.RawMessage `json:"last"`
		} `json:"tokenUsage"`
	}
	readable := json.Unmarshal(params, &p) == nil && len(p.TokenUsage.Last) > 0
	if !readable {
		return nil // not a usage update this stream can read
	}
	total := compactJSON(p.TokenUsage.Total)
	prev := f.log.lastTotal()
	if total != "" && total == prev {
		return nil
	}
	if decreased(prev, total) {
		f.reportOnce(fmt.Sprintf("Codex session %s: its token usage went down; no more usage is shown for it", f.id))
	}
	if err := f.flushDeltas(); err != nil {
		return err
	}
	return f.append(logEntry{Op: opUsage, TurnID: p.TurnID, At: formatTime(time.Now()), Total: p.TokenUsage.Total, Last: p.TokenUsage.Last}, "")
}

// decreased reports whether a usage total went down from prev.
func decreased(prev, total string) bool {
	var a, b tokenCounts
	if json.Unmarshal([]byte(prev), &a) != nil || json.Unmarshal([]byte(total), &b) != nil || !a.valid() || !b.valid() {
		return false
	}
	return *b.Input < *a.Input || *b.Cached < *a.Cached || *b.Output < *a.Output
}

// checkReadable counts a completed item the CLI's mapping can't read (the
// adapter drops it): params are an item/completed notification's. Items
// that read but aren't shown (reasoning) are by design, not counted.
func (f *follower) checkReadable(params any) {
	raw, ok := params.(json.RawMessage)
	if !ok {
		var err error
		if raw, err = json.Marshal(params); err != nil {
			f.unreadable()
			return
		}
	}
	if _, ok := transcript.CodexNotificationRecords(methodItemCompleted, raw, transcript.CodexLive{}); !ok {
		f.unreadable()
	}
}

// unreadable counts an item that can't be read and isn't shown: the first
// is reported at once, the total when Follow returns.
func (f *follower) unreadable() {
	f.unread++
	if f.unread == 1 {
		f.cfg.report(fmt.Sprintf("Codex session %s: an item couldn't be read and isn't shown", f.id))
	}
}

// delta coalesces a delta for an item not logged completed.
func (f *follower) delta(op string, params json.RawMessage) {
	var p struct {
		ItemID string `json:"itemId"`
		Delta  string `json:"delta"`
	}
	if json.Unmarshal(params, &p) != nil || p.ItemID == "" || p.Delta == "" || f.log.completed(p.ItemID) {
		return
	}
	key := op + "\x00" + p.ItemID
	d := f.pending[key]
	if d == nil {
		d = &pendingDelta{op: op, itemID: p.ItemID}
		f.pending[key] = d
		f.order = append(f.order, key)
	}
	d.text.WriteString(p.Delta)
}

// flushDeltas writes every pending delta, in the order first seen.
func (f *follower) flushDeltas() error {
	order := f.order
	f.order = nil
	for _, key := range order {
		if err := f.writeDelta(key); err != nil {
			return err
		}
	}
	return nil
}

// flushItem writes an item's pending deltas (before its completion).
func (f *follower) flushItem(itemID string) error {
	for _, op := range []string{opText, opOutput} {
		key := op + "\x00" + itemID
		if f.pending[key] == nil {
			continue
		}
		f.order = slices.DeleteFunc(f.order, func(k string) bool { return k == key })
		if err := f.writeDelta(key); err != nil {
			return err
		}
	}
	return nil
}

func (f *follower) writeDelta(key string) error {
	d := f.pending[key]
	delete(f.pending, key)
	if d == nil {
		return nil
	}
	return f.append(logEntry{Op: d.op, ItemID: d.itemID, At: formatTime(time.Now()), Text: d.text.String()}, d.itemID)
}

// logModel logs a model line when model is new.
func (f *follower) logModel(model string) error {
	if model == "" || model == f.model {
		return nil
	}
	f.model = model
	return f.append(logEntry{Op: opModel, At: formatTime(time.Now()), Model: model}, "")
}

// append appends an entry about itemID. An entry over the line limit is
// not logged: reported once per item, and counted.
func (f *follower) append(e logEntry, itemID string) error {
	err := f.log.append(e)
	if errors.Is(err, errLineTooLong) {
		f.reportOnce(fmt.Sprintf("Codex session %s: item %s is too large to stream (over 64 MiB); skipped", f.id, itemID))
		return nil
	}
	if err != nil {
		return err
	}
	f.dirty = true
	return nil
}

// start starts the stream on the log. A failure is a request failing for
// good.
func (f *follower) start() error {
	repo, id := f.cfg.Repo, f.id
	tr := sessionsource.Transcript{
		SessionID:  id,
		Agent:      AgentName,
		CWD:        repo,
		NewAdapter: func() sessionsource.Adapter { return newAdapter() },
		Open:       func() (*os.File, error) { return openRead(repo, id) },
		// The rollout attach streams this session from another source.
		FormatTag: formatDaemon,
	}
	sess, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		return fmt.Errorf("cannot start the stream of Codex session %s: %w", id, err)
	}
	f.sess = sess
	f.cfg.report("Streaming Codex session " + id)
	f.dirty = true
	return nil
}

// changed tells the stream the log grew since the last call.
func (f *follower) changed() {
	if f.dirty && f.sess != nil {
		f.dirty = false
		f.sess.Changed()
	}
}

// finish ends the session once the end settled: the last deltas, Ended,
// the final flush within cfg.FinalFlush, then the unsubscribe.
func (f *follower) finish() error {
	if err := f.flushDeltas(); err != nil {
		return f.fail(err)
	}
	f.changed()
	f.sess.Ended()
	f.flush()
	f.unsubscribe()
	f.cfg.report("Codex session " + f.id + " ended")
	return nil
}

// flush flushes the session under Follow's context bounded by
// cfg.FinalFlush, and returns by then even if the flush doesn't.
func (f *follower) flush() {
	ctx, cancel := context.WithTimeout(f.ctx, f.cfg.FinalFlush)
	defer cancel()
	result := make(chan error, 1)
	go func(sess sessionsource.Session) { result <- sess.Flush(ctx) }(f.sess)
	select {
	case err := <-result:
		if err != nil {
			f.cfg.report(fmt.Sprintf("Codex session %s: its last events were not all sent: %v", f.id, err))
		}
	case <-ctx.Done():
		if f.ctx.Err() != nil { // Follow's ctx ended: stopped, not timed out
			f.cfg.report(fmt.Sprintf("Stopped sending the last events of Codex session %s; the stream stays open.", f.id))
			return
		}
		f.cfg.report(fmt.Sprintf("Gave up sending the last events of Codex session %s after %v; the stream stays open.", f.id, f.cfg.FinalFlush))
	}
}

// unsubscribe ends our subscription, under a fresh short context (ctx may
// be cancelled already).
func (f *follower) unsubscribe() {
	if !f.subscribed {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), unsubscribeTimeout)
	defer cancel()
	_ = unsubscribe(ctx, f.c, f.id) //nolint:errcheck // best effort: the connection closes next
	f.subscribed = false
}

// fail reports err and returns it, after writing the pending deltas (best
// effort); the deferred stop stops the stream without ending it. When ctx
// was cancelled meanwhile, it is the ctx path instead.
func (f *follower) fail(err error) error {
	if f.ctx.Err() != nil {
		return f.cancelled()
	}
	_ = f.flushDeltas() //nolint:errcheck // best effort: failing already
	err = fmt.Errorf("codex: %w", err)
	f.cfg.report(err.Error() + "; the stream stays open")
	return err
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}

// reportOnce reports msg the first time it is seen (bounded: past 256,
// repeats may be reported again).
func (f *follower) reportOnce(msg string) {
	if f.reported[msg] {
		return
	}
	if len(f.reported) >= 256 {
		clear(f.reported)
	}
	f.reported[msg] = true
	f.cfg.report(msg)
}

// threadOf is a notification's threadId.
func threadOf(n notification) string {
	var p struct {
		ThreadID string `json:"threadId"`
	}
	_ = json.Unmarshal(n.Params, &p) //nolint:errcheck // "" for none
	return p.ThreadID
}

// settingsModel is a thread/settings/updated notification's model
// (ThreadSettingsUpdatedNotification: {threadId, threadSettings: {model,
// …}}).
func settingsModel(params json.RawMessage) string {
	var p struct {
		ThreadSettings struct {
			Model string `json:"model"`
		} `json:"threadSettings"`
	}
	if json.Unmarshal(params, &p) != nil {
		return ""
	}
	return p.ThreadSettings.Model
}

// formatTime is t as the log writes times: RFC 3339 UTC with milliseconds.
func formatTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }
