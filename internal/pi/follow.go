package pi

import (
	"context"
	"errors"
	"fmt"
	"os"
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
	// endQuiet is how long the file must be quiet after end closes before
	// the session is ended: Pi may still be writing it.
	endQuiet = 750 * time.Millisecond
	// endSettleMax bounds that wait when writes keep coming.
	endSettleMax = 5 * time.Second
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second
)

const watchStopped = "pi: the file watcher stopped; restart 'entire stream'"

// NotStreaming starts every Report line that means Follow refused the
// session's file (it is retried on the file's next write), and no other:
// the command keeps those lines for its summary.
const NotStreaming = "Not streaming Pi session"

// Follow streams session s, started on sessions, until ctx ends or end is
// closed. The stream starts once the file exists and its header is written
// (at once, or when Pi writes it); writes call Changed 250 ms after the first
// of a burst. When end is closed (Pi exited), Follow waits until the file
// has been quiet for 750 ms (at most 5 s), ends the session (session.close),
// flushes it within Config.FinalFlush, stops it and returns nil. When ctx
// ends first, the stream is only stopped: it stays open for a resume. A nil
// end never closes. Follow returns an error only when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.store == nil {
		return errors.New("pi: Follow needs a session from Expect or Locate")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	// The watch covers a folder Pi hasn't created yet through its nearest
	// existing ancestor; subscribe before reading anything.
	watch, err := newDirectoryWatch(s.store)
	if err != nil {
		return err
	}
	defer func() { _ = watch.close() }()
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, watch: watch, s: s, reported: map[string]bool{}}
	defer f.stop()
	f.wake(time.Now())
	if f.sess == nil && !f.refused {
		f.cfg.Report("Waiting for Pi session file " + s.File)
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
	refused  bool            // the file was seen and refused (see refuse)

	id       string                // the header's session ID, once started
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
			f.wake(now) // a file written at the last moment starts now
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

// refuse reports once that the file is not streamed, and why: msg follows
// NotStreaming.
func (f *follower) refuse(msg string) {
	f.refused = true
	f.reportOnce(NotStreaming + msg)
}

// recover handles a watcher error: an overflow may have hidden any change,
// so the file is treated as changed; anything else is fatal (no polling
// fallback).
func (f *follower) recover(err error) error {
	if !errors.Is(err, fsnotify.ErrEventOverflow) {
		return fmt.Errorf("pi: the file watcher failed (no polling fallback): %w", err)
	}
	f.cfg.Report("File notifications overflowed; rechecking the Pi session file.")
	if err := f.watch.refresh(); err != nil {
		return err
	}
	f.reconcile(f.watch.allChanges())
	return nil
}

// reconcile applies file notifications: a change of the session's file, or
// of the whole folder, wakes it. Other files in the folder are ignored,
// never read.
func (f *follower) reconcile(changes []storeChange) {
	for _, ch := range changes {
		if ch.name == "" || ch.name == f.s.name {
			f.wake(time.Now())
			return
		}
	}
}

// wake reacts to a write of the file: it starts the stream if it isn't yet
// (and the file has its header), and schedules one Changed after
// changeDelay. A pending Changed is not pushed back, so a steady stream of
// writes is still read. While the end settles, any write pushes it back, up
// to endBy.
func (f *follower) wake(now time.Time) {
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
		return
	}
	if f.changeAt.IsZero() {
		f.changeAt = now.Add(changeDelay)
	}
}

// start starts the stream once the file exists and has its header, if the
// header names the expected session (when known) and a cwd inside the
// checkout. A failure is reported once and retried on the file's next
// write.
func (f *follower) start() {
	st, name, file := f.s.store, f.s.name, f.s.File
	ok, err := st.present(name)
	if errors.Is(err, ErrNotRegular) {
		f.refuse(" file " + file + ": it is a symbolic link or not a regular file.")
		return
	}
	if err != nil {
		f.refuse(" file " + file + ": " + err.Error())
		return
	}
	if !ok {
		return // not written yet: its creation wakes it
	}
	h, err := st.header(name)
	switch {
	case errors.Is(err, errNoHeader):
		return // Pi is writing it: the rest of the line wakes it
	case errors.Is(err, errBadHeader):
		f.refuse(" file " + file + ": " + errBadHeader.Error() + ".")
		return
	case err != nil:
		f.refuse(" file " + file + ": " + err.Error())
		return
	case f.s.ID != "" && h.ID != f.s.ID:
		f.refuse(" file " + file + ": its header names session " + h.ID + ", not " + f.s.ID + ".")
		return
	case !newCheckout(f.cfg.Repo).contains(h.CWD):
		f.refuse(" " + h.ID + " (" + file + "): it ran in " + h.CWD + ", outside " + f.cfg.Repo + ".")
		return
	}
	tr := sessionsource.Transcript{
		SessionID:  h.ID,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewPiAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + h.ID + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess, f.id = started, h.ID
	f.cfg.Report("Streaming Pi session " + h.ID)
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
// none: its file was refused, or never written), then flushes its last
// events and session.close within cfg.FinalFlush (stop, deferred, stops it).
func (f *follower) finish() {
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report("Pi session file " + f.s.File + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report("Pi session file " + f.s.File + " was not written; nothing was streamed.")
		return
	}
	f.sess.Ended()
	f.flush()
	f.cfg.Report("Pi session " + f.id + " ended")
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
			f.cfg.Report(fmt.Sprintf("Pi session %s: its last events were not all sent: %v", f.id, err))
		}
	case <-ctx.Done():
		if f.ctx.Err() != nil { // Follow's ctx ended: stopped, not timed out
			f.cfg.Report(fmt.Sprintf("Stopped sending the last events of Pi session %s; the stream stays open.", f.id))
			return
		}
		f.cfg.Report(fmt.Sprintf("Gave up sending the last events of Pi session %s after %v; the stream stays open.", f.id, f.cfg.FinalFlush))
	}
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
