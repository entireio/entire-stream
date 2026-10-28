package cursor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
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
// For a new session (Expect), Follow watches the transcripts folder until
// the session's folder appears. Should Cursor ignore --new-session-id and
// name the session itself, Follow takes the one new session folder whose
// chat Cursor made for the launch folder, as long as no chat of s.ID was
// made (Cursor honoured the ID), and refuses to guess between several.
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
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s, id: s.ID, finding: s.known != nil, reported: map[string]bool{}}
	target := sessionPlace(cfg, s.folder, s.ID)
	if f.finding {
		target = transcriptsPlace(cfg, s.folder)
	}
	// The watch covers a folder Cursor hasn't created yet through its
	// nearest existing ancestor; subscribe before reading anything.
	watch, err := newDirectoryWatch(target)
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

	// id is the session followed: s.ID, or the one Cursor named itself.
	id string
	// finding is set while a new session's folder is looked for in the
	// transcripts folder.
	finding  bool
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
			if ok && (name == "" || f.finding || name == f.id+".jsonl") {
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

// wake reacts to a change: it finds a new session's folder, starts the
// stream if it isn't yet (and the transcript exists), and schedules one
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
	if f.finding {
		if err := f.find(); err != nil {
			return err
		}
	}
	if f.sess == nil && !f.finding {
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

// find looks for a new session's folder in the transcripts folder, and
// moves the watch to it once found (the watch is then on the folder before
// the transcript is looked at).
func (f *follower) find() error {
	transcripts := transcriptsPlace(f.cfg, f.s.folder)
	names, err := transcripts.dirs(maxKnown)
	if err != nil {
		f.reportOnce("Cannot look for the Cursor session's transcript yet: " + err.Error())
		return nil //nolint:nilerr // retried at the next change
	}
	var id string
	switch fresh := slices.DeleteFunc(names, func(n string) bool { return f.s.known[n] || !ValidID(n) }); {
	case slices.Contains(fresh, f.s.ID):
		id = f.s.ID
	case f.chatMade(f.s.ID) || len(fresh) == 0:
		return nil // Cursor took the ID: its folder comes with the first step
	case len(fresh) > 1:
		f.refuse(fmt.Sprintf(": Cursor did not use session ID %s, and %d new sessions appeared in %s; not guessing which is this one.", f.s.ID, len(fresh), transcripts.dir))
		return nil
	case !f.chatMade(fresh[0]):
		return nil // not a chat of the launch folder
	default:
		id = fresh[0]
		f.cfg.Report(fmt.Sprintf("Cursor did not use session ID %s; following its new session %s", f.s.ID, id))
	}
	f.finding, f.id = false, id
	f.s.File = transcriptPath(f.cfg, f.s.folder, id)
	return f.watch.retarget(sessionPlace(f.cfg, f.s.folder, id))
}

// chatMade reports whether Cursor made chat id for the launch folder: it
// makes it at launch, before any transcript.
func (f *follower) chatMade(id string) bool {
	info, err := os.Lstat(newPlace(f.cfg.ConfigDir, chatsFolder, bucketName(physical(f.s.Dir)), id).dir)
	return err == nil && info.IsDir()
}

// start starts the stream once the transcript exists. A failure is reported
// once and retried on the transcript's next write.
func (f *follower) start() {
	folder, name, file := sessionPlace(f.cfg, f.s.folder, f.id), f.id+".jsonl", f.s.File
	_, ok, err := folder.stat(name)
	switch {
	case errors.Is(err, ErrNotRegular):
		f.refuse(" " + f.id + " (" + file + "): it is a symbolic link or not a regular file.")
		return
	case err != nil:
		f.refuse(" " + f.id + " (" + file + "): " + err.Error())
		return
	case !ok:
		return // not written yet: its creation wakes it
	}
	tr := sessionsource.Transcript{
		SessionID:  f.id,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewCursorAdapter() },
		Open:       func() (*os.File, error) { return folder.openRead(name) },
		// Cursor truncates and rewrites the transcript at each turn's start.
		RewritesInPlace: true,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + f.id + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess = started
	f.cfg.Report("Streaming Cursor session " + f.id)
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
// none: its transcript was refused, or never written), then flushes its
// last events and session.close within cfg.FinalFlush (stop, deferred,
// stops it).
func (f *follower) finish() {
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report("Cursor session " + f.id + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report("Cursor session " + f.id + " wrote no transcript (" + f.s.File + "); nothing was streamed.")
		return
	}
	f.sess.Ended()
	f.flush()
	f.cfg.Report("Cursor session " + f.id + " ended")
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
			f.cfg.Report(fmt.Sprintf("Cursor session %s: its last events were not all sent: %v", f.id, err))
		}
	case <-ctx.Done():
		if f.ctx.Err() != nil { // Follow's ctx ended: stopped, not timed out
			f.cfg.Report(fmt.Sprintf("Stopped sending the last events of Cursor session %s; the stream stays open.", f.id))
			return
		}
		f.cfg.Report(fmt.Sprintf("Gave up sending the last events of Cursor session %s after %v; the stream stays open.", f.id, f.cfg.FinalFlush))
	}
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
