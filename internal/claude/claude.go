// Package claude finds a Claude Code session's transcript, watches it and
// its subagents' transcripts through native file notifications, and says
// when they changed or ended. It hands each transcript, with the CLI's
// Claude adapter, to sessionsource. It owns only where Claude's transcripts
// are and when they change: it knows nothing about the stream protocol,
// event shapes or HTTP, and it never writes to Claude's files or settings.
package claude

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/entireio/cli/transcript"
	"github.com/fsnotify/fsnotify"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// AgentName is session.open's agent name for Claude sessions.
const AgentName = "Claude Code"

// Config says which checkout and which Claude home the sessions are in.
type Config struct {
	// Repo is the checkout root, absolute. Sessions that ran in it or in any
	// folder inside it are accepted.
	Repo       string
	ClaudeHome string // Claude's config directory (~/.claude), absolute
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the
	// ended sessions still have, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

// Session is a Claude session found by Locate or expected by Expect: what
// Follow streams.
type Session struct {
	// ID is Claude's session ID, the stream's session ID.
	ID string
	// Dir is the folder the session ran in: its transcript's cwd (Locate),
	// or the folder it is launched in (Expect).
	Dir string
	// Transcript is the transcript's path, for messages only: it is always
	// opened from the Claude home, never through this path.
	Transcript string

	store *store // the project store holding the transcript
}

const (
	// changeDelay coalesces a burst of writes into one Changed.
	changeDelay = 250 * time.Millisecond
	// endQuiet is how long the transcripts must be quiet after end closes
	// before the session is ended: Claude may still be flushing them.
	endQuiet = 750 * time.Millisecond
	// endSettleMax bounds that wait when writes keep coming.
	endSettleMax = 5 * time.Second
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second

	maxSubagentSessions = 256
)

// Follow streams session s and its subagents, started on sessions, until
// ctx ends or end is closed. The root's stream starts once its transcript
// exists (at once, or when Claude creates it); each subagent transcript in
// its subagents/ folder starts a child stream <id>:agent:<agentId>. Writes
// call Changed 250 ms after the first of a burst; idle sessions have no
// timers and no reads.
//
// When end is closed (Claude exited), Follow waits until the transcripts
// have been quiet for 750 ms (at most 5 s), ends the root and its
// subagents (Ended: session.close), flushes them within Config.FinalFlush,
// stops them and returns nil. When ctx ends first, every stream is only
// stopped, never ended: it stays open for a resume. A nil end never closes.
// Follow returns an error only when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.store == nil {
		return errors.New("claude: Follow needs a session from Locate or Expect")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	if s.store.prefix != "" {
		found, err := awaitStore(ctx, cfg, &s, end)
		if err != nil || !found {
			return err
		}
	}
	subagents, err := s.store.subagents(s.ID)
	if err != nil {
		return err
	}
	watch, err := newDirectoryWatch(s.store)
	if err != nil {
		return err
	}
	defer func() { _ = watch.close() }()
	// Subscribe before listing children or reading anything.
	if err := watch.add(subagents); err != nil {
		return err
	}
	name, _, err := s.store.file(s.ID)
	if err != nil {
		return err
	}
	f := &follower{
		ctx: ctx, cfg: cfg, starter: sessions, watch: watch,
		root:      &tracked{id: s.ID, name: name, store: s.store},
		subagents: subagents, children: map[string]*tracked{}, reported: map[string]bool{},
	}
	defer f.stopAll()
	f.wake(f.root, time.Now())
	if f.root.sess == nil {
		f.cfg.Report("Waiting for Claude session " + s.ID + "'s transcript " + s.Transcript)
	}
	f.discover()
	return f.loop(end)
}

// awaitStore waits until the project store of s, known only by its prefix
// (a launch folder with a long store name), holds s's transcript, and sets
// s to it. It watches the projects directory and every store with that
// prefix, since Claude may create the store before the transcript. found is
// false when ctx ends first, or end is closed with no transcript yet
// (reported, as when a known store gets none).
func awaitStore(ctx context.Context, cfg Config, s *Session, end <-chan struct{}) (found bool, err error) {
	name, _, err := s.store.file(s.ID)
	if err != nil {
		return false, err
	}
	watch, err := newDirectoryWatch(newStore(s.store.home, "projects"))
	if err != nil {
		return false, err
	}
	defer func() { _ = watch.close() }()
	cfg.Report("Waiting for Claude session " + s.ID + "'s transcript " + s.Transcript)
	watched := map[string]bool{}
	resolve := func() bool {
		st, candidates, err := s.store.findLong(name)
		if st != nil {
			s.store, s.Transcript = st, filepath.Join(st.dir, name)
			return true
		}
		if err != nil {
			return false // the projects directory doesn't exist yet: watched
		}
		for _, c := range candidates {
			if !watched[c.dir] {
				watched[c.dir] = true
				if err := watch.add(c); err != nil {
					cfg.Report("Claude session " + s.ID + ": cannot watch " + c.dir + ": " + err.Error())
				}
			}
		}
		return false
	}
	for {
		if resolve() {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, nil
		case <-end:
			if resolve() {
				return true, nil
			}
			cfg.Report("Claude session " + s.ID + " wrote no transcript; nothing was streamed.")
			return false, nil
		case event, ok := <-watch.watcher.Events:
			if !ok {
				return false, errors.New(watchStopped)
			}
			if _, err := watch.changed(event); err != nil {
				return false, err
			}
		case err, ok := <-watch.watcher.Errors:
			if !ok {
				return false, errors.New(watchStopped)
			}
			if !errors.Is(err, fsnotify.ErrEventOverflow) {
				return false, fmt.Errorf("claude: the file watcher failed (no polling fallback): %w", err)
			}
			if err := watch.refresh(); err != nil {
				return false, err
			}
		}
	}
}

// tracked is one transcript: the root session or a subagent.
type tracked struct {
	id    string
	name  string // transcript file name in store
	store *store
	child bool // a subagent of the root

	sess     sessionsource.Session // nil until started
	changeAt time.Time             // a debounced Changed is due (zero: none)
}

// follower is Follow's state, owned by its loop goroutine.
type follower struct {
	ctx       context.Context // Follow's: bounds every Start
	cfg       Config
	starter   Starter
	watch     *directoryWatch
	root      *tracked
	subagents *store              // the root's subagents/ folder
	children  map[string]*tracked // by agent ID
	reported  map[string]bool     // messages reported once
	// endAt, endBy: end was closed; quiet until endAt, at most until endBy.
	endAt, endBy time.Time
}

const watchStopped = "claude: the file watcher stopped; restart 'entire stream'"

func (f *follower) loop(end <-chan struct{}) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		// A nil channel disables the timer arm completely while idle.
		var due <-chan time.Time
		if next := f.nextDue(); !next.IsZero() {
			timer.Reset(time.Until(next))
			due = timer.C
		} else {
			timer.Stop()
		}
		select {
		case <-f.ctx.Done():
			return nil
		case <-end:
			end = nil
			now := time.Now()
			f.endAt, f.endBy = now.Add(endQuiet), now.Add(endSettleMax)
			f.wake(f.root, now) // a transcript created at the last moment starts now
		case event, ok := <-f.watch.watcher.Events:
			if !ok {
				return errors.New(watchStopped)
			}
			changes, err := f.watch.changed(event)
			if err != nil {
				return err
			}
			f.reconcile(changes)
		case err, ok := <-f.watch.watcher.Errors:
			if !ok {
				return errors.New(watchStopped)
			}
			if err := f.recover(err); err != nil {
				return err
			}
		case <-due:
			now := time.Now()
			f.fire(now)
			if !f.endAt.IsZero() && !f.endAt.After(now) {
				f.finish()
				return nil
			}
		}
	}
}

// reportOnce reports msg the first time it is seen. The set is bounded:
// past it, repeats may be reported again rather than memory growing.
func (f *follower) reportOnce(msg string) {
	if f.reported[msg] {
		return
	}
	if len(f.reported) >= 256 {
		clear(f.reported)
	}
	f.reported[msg] = true
	f.cfg.Report(msg)
}

// recover handles a watcher error: an overflow may have hidden any change,
// so everything is reconciled; anything else is fatal (no polling fallback).
func (f *follower) recover(err error) error {
	if !errors.Is(err, fsnotify.ErrEventOverflow) {
		return fmt.Errorf("claude: the file watcher failed (no polling fallback): %w", err)
	}
	f.cfg.Report("File notifications overflowed; rechecking the observed Claude transcripts.")
	if err := f.watch.refresh(); err != nil {
		return err
	}
	f.reconcile(f.watch.allChanges())
	return nil
}

// child tracks subagent agentID and starts it if its transcript exists. It
// returns nil when the limit is reached (reported) or agentID is invalid.
func (f *follower) child(agentID string) *tracked {
	if len(f.children) >= maxSubagentSessions {
		f.reportOnce(fmt.Sprintf("Not streaming more Claude subagents of session %s: the limit is %d.", f.root.id, maxSubagentSessions))
		return nil
	}
	name, _, err := f.subagents.file(agentID)
	if err != nil {
		return nil
	}
	c := &tracked{id: childSessionID(f.root.id, agentID), name: name, store: f.subagents, child: true}
	f.children[agentID] = c
	f.wake(c, time.Now())
	return c
}

// discover tracks the subagent transcripts already in the subagents folder.
func (f *follower) discover() {
	ids, err := f.subagents.listAgents()
	if err != nil {
		f.reportOnce("Claude session " + f.root.id + ": cannot list its subagents: " + err.Error())
		return
	}
	now := time.Now()
	for _, id := range ids {
		if c := f.children[id]; c != nil {
			f.wake(c, now)
		} else if f.child(id) == nil {
			break
		}
	}
}

// reconcile applies file notifications: a write wakes the transcript it
// names, a new subagent transcript starts it. Other sessions' transcripts
// in the same project store are ignored, never read.
func (f *follower) reconcile(changes []storeChange) {
	now := time.Now()
	for _, ch := range changes {
		if ch.store != f.subagents {
			if ch.name == "" || ch.name == f.root.name {
				f.wake(f.root, now)
			}
			continue
		}
		if ch.name == "" {
			f.discover()
			continue
		}
		id := agentIDFromFile(ch.name)
		if id == "" {
			continue
		}
		if c := f.children[id]; c != nil {
			f.wake(c, now)
			continue
		}
		// A removal is no discovery.
		if ok, err := f.subagents.present(ch.name); ok || err != nil {
			f.child(id)
		}
	}
}

// wake reacts to a write of t: it starts t if it isn't yet (and its
// transcript exists), and schedules one Changed after changeDelay. A
// pending Changed is not pushed back, so a steady stream of writes is still
// read. While the end settles, any write pushes it back, up to endBy.
func (f *follower) wake(t *tracked, now time.Time) {
	if !f.endAt.IsZero() {
		f.endAt = now.Add(endQuiet)
		if f.endAt.After(f.endBy) {
			f.endAt = f.endBy
		}
	}
	if t.sess == nil {
		f.start(t)
	}
	if t.sess == nil {
		return
	}
	if t.changeAt.IsZero() {
		t.changeAt = now.Add(changeDelay)
	}
}

// start starts t's stream once its transcript exists. A failure is
// reported once and retried on the transcript's next write.
func (f *follower) start(t *tracked) {
	ok, err := t.store.present(t.name)
	if errors.Is(err, errNotRegular) {
		f.reportOnce("Not streaming Claude session " + t.id + ": its transcript is not a regular file (symlinks are refused).")
		return
	}
	if err != nil {
		f.reportOnce("Claude session " + t.id + ": " + err.Error())
		return
	}
	if !ok {
		return // not written yet: its creation wakes it
	}
	st, name := t.store, t.name
	tr := sessionsource.Transcript{
		SessionID:  t.id,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewClaudeAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
		Model:      lineModel,
	}
	if t.child {
		tr.ParentSessionID = f.root.id
	} else {
		// Only the root links the subagents it launches (to its child streams).
		tr.Subagents = subagentNaming(t.id)
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.reportOnce("Claude session " + t.id + ": cannot start its stream: " + err.Error())
		return
	}
	t.sess = started
	if !t.child {
		f.cfg.Report("Streaming Claude session " + t.id)
	}
}

func (f *follower) nextDue() time.Time {
	next := f.endAt
	earliest := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	earliest(f.root.changeAt)
	for _, c := range f.children {
		earliest(c.changeAt)
	}
	return next
}

// fire runs the debounced Changed calls that are due.
func (f *follower) fire(now time.Time) {
	for _, c := range f.children {
		changed(c, now)
	}
	changed(f.root, now)
}

func changed(t *tracked, now time.Time) {
	if t.changeAt.IsZero() || t.changeAt.After(now) {
		return
	}
	t.changeAt = time.Time{}
	if t.sess != nil {
		t.sess.Changed()
	}
}

// finish ends the root and its subagents once the end settled: with no
// hooks, a subagent's own end is never seen, so they all end with the root.
// Then their last events and session.close are flushed within
// cfg.FinalFlush (stopAll, deferred, stops them).
func (f *follower) finish() {
	var ended []*tracked
	for _, c := range f.children {
		if c.sess != nil {
			c.sess.Ended()
			ended = append(ended, c)
		}
	}
	if f.root.sess == nil {
		f.cfg.Report("Claude session " + f.root.id + " wrote no transcript; nothing was streamed.")
	} else {
		f.root.sess.Ended()
		ended = append(ended, f.root)
	}
	f.flush(ended)
	f.cfg.Report("Claude session " + f.root.id + " ended")
}

// flush flushes sessions concurrently under Follow's context bounded by
// cfg.FinalFlush, and returns by then even if a flush doesn't.
func (f *follower) flush(sessions []*tracked) {
	if len(sessions) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(f.ctx, f.cfg.FinalFlush)
	defer cancel()
	type result struct {
		id  string
		err error
	}
	results := make(chan result, len(sessions))
	for _, t := range sessions {
		go func(id string, sess sessionsource.Session) {
			results <- result{id, sess.Flush(ctx)}
		}(t.id, t.sess)
	}
	for range sessions {
		select {
		case r := <-results:
			if r.err != nil {
				f.cfg.Report("Claude session " + r.id + ": its last events were not all sent: " + r.err.Error())
			}
		case <-ctx.Done():
			if f.ctx.Err() != nil { // Follow's ctx ended: stopped, not timed out
				f.cfg.Report(fmt.Sprintf("Stopped sending the last events of Claude session %s; streams not closed yet stay open.", f.root.id))
				return
			}
			f.cfg.Report(fmt.Sprintf("Gave up sending the last events of Claude session %s after %v; streams not closed yet stay open.", f.root.id, f.cfg.FinalFlush))
			return
		}
	}
}

// stopAll stops every started stream (ended or not).
func (f *follower) stopAll() {
	for _, c := range f.children {
		stop(c)
	}
	stop(f.root)
}

func stop(t *tracked) {
	if t.sess != nil {
		t.sess.Stop()
		t.sess = nil
	}
}

// projectsDir is <home>/projects, where Claude keeps one project store per
// launch directory.
func projectsDir(home string) string { return filepath.Join(home, "projects") }
