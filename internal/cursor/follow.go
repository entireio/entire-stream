package cursor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/entireio/cli/transcript"
	"github.com/fsnotify/fsnotify"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const (
	// changeDelay coalesces a burst of writes into one Changed.
	changeDelay = 250 * time.Millisecond
	// endQuiet is how long the transcript must be quiet after end closes
	// before the session is ended: Cursor writes it asynchronously and may
	// still be writing it.
	endQuiet = 750 * time.Millisecond
	// endSettleMax bounds that wait when writes keep coming.
	endSettleMax = 5 * time.Second
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second
)

const watchStopped = "cursor: the file watcher stopped; restart 'entire stream'"

// NotStreaming starts every Report line that means Follow refused the
// session's transcript (it is retried on its next write), and no other: the
// command keeps those lines for its summary.
const NotStreaming = "Not streaming Cursor session"

// Follow streams session s, started on sessions, until ctx ends or end is
// closed. The stream starts once the transcript exists (Cursor writes it at
// the first step after the first prompt); writes call Changed 250 ms after
// the first of a burst. Cursor rewrites the transcript in place at the
// start of each turn, which sessionsource replays (RewritesInPlace).
//
// Follow only ever streams s.ID: a new session (Expect) is watched for at
// its own folder, through the nearest one that exists. Another session that
// appears meanwhile (another cursor-agent in the same folder, an older chat
// resumed there, the IDE's agent, or Cursor naming its session itself) is
// never taken; should cursor-agent exit without writing s.ID's transcript,
// the end report names the new ones that appeared instead.
//
// When end is closed (Cursor exited), Follow waits until the transcript has
// been quiet for 750 ms (at most 5 s), ends the session (session.close),
// flushes it within Config.FinalFlush, stops it and returns nil. When ctx
// ends first, the stream is only stopped: it stays open for a resume. A nil
// end never closes. Follow returns an error only when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.folder == "" {
		return errors.New("cursor: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s, reported: map[string]bool{}}
	// The watch covers a folder Cursor hasn't created yet through its
	// nearest existing ancestor; subscribe before reading anything.
	watch, err := newDirectoryWatch(sessionPlace(cfg, s.folder, s.ID))
	if err != nil {
		return err
	}
	f.watch = watch
	defer func() { _ = watch.close() }()
	defer f.stop()
	if err := f.wake(time.Now()); err != nil {
		return err
	}
	if f.sess == nil && !f.refused {
		f.cfg.Report("Waiting for Cursor session transcript " + s.File)
	}
	return f.loop(end)
}

// follower is Follow's state, owned by its loop goroutine.
type follower struct {
	ctx      context.Context // Follow's: bounds every Start
	cfg      Config
	starter  Starter
	watch    *directoryWatch
	s        Session
	reported map[string]bool // messages reported once
	refused  bool            // the transcript was seen and refused (see refuse)

	sess     sessionsource.Session // nil until started
	changeAt time.Time             // a debounced Changed is due (zero: none)
	// endAt, endBy: end was closed; quiet until endAt, at most until endBy.
	endAt, endBy time.Time
}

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
			if err := f.wake(now); err != nil { // a transcript written at the last moment starts now
				return err
			}
		case event, ok := <-f.watch.watcher.Events:
			if !ok {
				return errors.New(watchStopped)
			}
			name, ok, err := f.watch.changed(event)
			if err != nil {
				return err
			}
			if ok && (name == "" || name == f.s.ID+".jsonl") {
				if err := f.wake(time.Now()); err != nil {
					return err
				}
			}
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

// refuse reports once that the transcript is not streamed, and why: msg
// follows NotStreaming.
func (f *follower) refuse(msg string) {
	f.refused = true
	f.reportOnce(NotStreaming + msg)
}

// recover handles a watcher error: an overflow may have hidden any change,
// so the folder is rechecked; anything else is fatal (no polling fallback).
func (f *follower) recover(err error) error {
	if !errors.Is(err, fsnotify.ErrEventOverflow) {
		return fmt.Errorf("cursor: the file watcher failed (no polling fallback): %w", err)
	}
	f.cfg.Report("File notifications overflowed; rechecking the Cursor session transcript.")
	if err := f.watch.refresh(); err != nil {
		return err
	}
	return f.wake(time.Now())
}

// wake reacts to a change: it starts the stream if it isn't yet (and the
// transcript exists), and schedules one
// Changed after changeDelay. A pending Changed is not pushed back, so a
// steady stream of writes is still read. While the end settles, any write
// pushes it back, up to endBy.
func (f *follower) wake(now time.Time) error {
	if !f.endAt.IsZero() {
		f.endAt = now.Add(endQuiet)
		if f.endAt.After(f.endBy) {
			f.endAt = f.endBy
		}
	}
	if f.sess == nil {
		f.start()
	}
	if f.sess == nil {
		return nil
	}
	if f.changeAt.IsZero() {
		f.changeAt = now.Add(changeDelay)
	}
	return nil
}

// start starts the stream once the transcript exists. A failure is reported
// once and retried on the transcript's next write.
func (f *follower) start() {
	id := f.s.ID
	folder, name, file := sessionPlace(f.cfg, f.s.folder, id), id+".jsonl", f.s.File
	_, ok, err := folder.stat(name)
	switch {
	case errors.Is(err, ErrNotRegular):
		f.refuse(" " + id + " (" + file + "): it is a symbolic link or not a regular file.")
		return
	case err != nil:
		f.refuse(" " + id + " (" + file + "): " + err.Error())
		return
	case !ok:
		return // not written yet: its creation wakes it
	}
	tr := sessionsource.Transcript{
		SessionID:  id,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewCursorAdapter() },
		Open:       func() (*os.File, error) { return folder.openRead(name) },
		// Cursor truncates and rewrites the transcript at each turn's start.
		RewritesInPlace: true,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + id + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess = started
	f.cfg.Report("Streaming Cursor session " + id)
}

func (f *follower) nextDue() time.Time {
	next := f.endAt
	if !f.changeAt.IsZero() && (next.IsZero() || f.changeAt.Before(next)) {
		next = f.changeAt
	}
	return next
}

// fire runs the debounced Changed if it is due.
func (f *follower) fire(now time.Time) {
	if f.changeAt.IsZero() || f.changeAt.After(now) {
		return
	}
	f.changeAt = time.Time{}
	if f.sess != nil {
		f.sess.Changed()
	}
}

// finish ends the session once the end settled (or says why there is
// none: its transcript was refused, or never written, naming the new
// sessions that appeared instead), then flushes its
// last events and session.close within cfg.FinalFlush (stop, deferred,
// stops it).
func (f *follower) finish() {
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report("Cursor session " + f.s.ID + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report("Cursor session " + f.s.ID + " wrote no transcript (" + f.s.File + "); nothing was streamed.")
		if others := f.others(); len(others) > 0 {
			if len(others) > 3 {
				others = append(others[:3], fmt.Sprintf("and %d more", len(others)-3))
			}
			f.cfg.Report(fmt.Sprintf("New Cursor sessions appeared in %s and were not streamed (entire stream follows only the session it launched): %s", transcriptsPlace(f.cfg, f.s.folder).dir, strings.Join(others, ", ")))
		}
		return
	}
	f.sess.Ended()
	f.flush()
	f.cfg.Report("Cursor session " + f.s.ID + " ended")
}

// others is, for a new session (Expect), the session folders other than
// its own that appeared in the transcripts folder since: never streamed.
func (f *follower) others() []string {
	if f.s.known == nil {
		return nil
	}
	names, err := transcriptsPlace(f.cfg, f.s.folder).dirs(maxKnown)
	if err != nil {
		return nil
	}
	return slices.DeleteFunc(names, func(n string) bool { return f.s.known[n] || n == f.s.ID || !ValidID(n) })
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
			f.cfg.Report(fmt.Sprintf("Cursor session %s: its last events were not all sent: %v", f.s.ID, err))
		}
	case <-ctx.Done():
		if f.ctx.Err() != nil { // Follow's ctx ended: stopped, not timed out
			f.cfg.Report(fmt.Sprintf("Stopped sending the last events of Cursor session %s; the stream stays open.", f.s.ID))
			return
		}
		f.cfg.Report(fmt.Sprintf("Gave up sending the last events of Cursor session %s after %v; the stream stays open.", f.s.ID, f.cfg.FinalFlush))
	}
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
