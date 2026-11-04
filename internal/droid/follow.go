package droid

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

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
	// the session is ended: Droid may still be writing it.
	endQuiet = 750 * time.Millisecond
	// endSettleMax bounds that wait when writes keep coming.
	endSettleMax = 5 * time.Second
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second
	// maxIgnored bounds the new files of the folder remembered as not the
	// session (Workers' and others').
	maxIgnored = 1 << 12
)

const watchStopped = "droid: the file watcher stopped; restart 'entire stream'"

// NotStreaming starts every Report line that means Follow refused the
// session's file (it is retried on the file's next write) or could not tell
// which new file is the session, and no other: the command keeps those
// lines for its summary.
const NotStreaming = "Not streaming Droid session"

// Follow streams session s, started on sessions, until ctx ends or end is
// closed. For a session from Expect, it first finds the file: the first new
// file of the session folder whose complete header is not a Worker's and
// names s.Dir as its cwd. Two such files at once are both refused (another
// droid runs in the folder). The stream starts once the file and its header
// are written; writes call Changed 250 ms after the first of a burst. Droid
// rewrites the file's first line in place, and may rename a new copy over
// it: the Transcript sets RewritesInPlace, so sessionsource replays the file
// then, and Follow only wakes it. When
// end is closed (Droid exited), Follow waits until the file has been quiet
// for 750 ms (at most 5 s), ends the session (session.close), flushes it
// within Config.FinalFlush, stops it and returns nil. When ctx ends first,
// the stream is only stopped: it stays open for a resume. A nil end never
// closes. Follow returns an error only when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.store == nil {
		return errors.New("droid: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	// The watch covers a folder Droid hasn't created yet through its nearest
	// existing ancestor; subscribe before reading anything.
	watch, err := newDirectoryWatch(s.store)
	if err != nil {
		return err
	}
	defer func() { _ = watch.close() }()
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, watch: watch, s: s, reported: map[string]bool{}, ignored: map[string]string{}, unread: map[string]string{}}
	defer f.stop()
	f.wake(time.Now())
	if f.sess == nil && !f.refused {
		if s.name == "" {
			f.cfg.Report("Waiting for the new Droid session's file in " + s.store.dir)
		} else {
			f.cfg.Report("Waiting for Droid session file " + s.File)
		}
	}
	return f.loop(end)
}

// follower is Follow's state, owned by its loop goroutine.
type follower struct {
	ctx      context.Context // Follow's: bounds every Start
	cfg      Config
	starter  Starter
	watch    *directoryWatch
	s        Session         // its name and File are set once a new session's file is found
	reported map[string]bool // messages reported once
	refused  bool            // the file was seen and refused (see refuse)
	// ignored holds the new files of the folder that are not the session,
	// with why: a Worker's, another folder's, or not a session file. They
	// are never read again.
	ignored map[string]string
	// unread holds the new files of the folder whose header could not be
	// read (a transient error), with why: they are read again on the next
	// write.
	unread map[string]string
	// ambiguous is set when two new session files appeared at once, or the
	// folder grew past maxFolderFiles: no file is streamed.
	ambiguous bool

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
			name, ok, err := f.watch.changed(event)
			if err != nil {
				return err
			}
			if ok {
				f.reconcile(name)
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
		return fmt.Errorf("droid: the file watcher failed (no polling fallback): %w", err)
	}
	f.cfg.Report("File notifications overflowed; rechecking the Droid session file.")
	if err := f.watch.refresh(); err != nil {
		return err
	}
	f.reconcile("")
	return nil
}

// reconcile applies a file notification: a change of the session's file
// (name), of any file while a new session's file is looked for, or of the
// whole folder (""), wakes it. Other files of the folder are ignored, never
// read, once the session's file is known.
func (f *follower) reconcile(name string) {
	if name == "" || f.s.name == "" || name == f.s.name {
		f.wake(time.Now())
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

// discover looks for a new session's file: the new files of the folder
// whose complete header is not a Worker's and names s.Dir (as given or with
// its links resolved) as cwd. It sets s's name and File when exactly one
// is; with two or more it refuses them all, for good. Each other new file
// is reported once with why it is not the session and set aside; a file
// whose header is not written yet, or could not be read, is looked at
// again on its next write.
func (f *follower) discover() bool {
	if f.ambiguous {
		return false
	}
	st := f.s.store
	entries, err := st.readDir()
	if errors.Is(err, os.ErrNotExist) {
		return false // not created yet: its creation wakes it
	}
	if err != nil {
		f.reportOnce("Cannot list " + st.dir + ": " + err.Error())
		return false
	}
	if len(entries) > maxFolderFiles {
		// The listing is cut: the new session's file may not be in it.
		f.ambiguous = true
		f.refuse(fmt.Sprintf(": %s has more than %d entries, so the new session's file can't be found in it.", st.dir, maxFolderFiles))
		return false
	}
	root, err := st.openRoot()
	if err != nil {
		f.reportOnce("Cannot open " + st.dir + ": " + err.Error())
		return false
	}
	defer root.Close()
	dirs := []string{f.s.Dir, droidCWD(f.s.Dir)}
	var found []string
	ids := map[string]string{}
	for _, file := range sessionFiles(st, entries) {
		if _, ignored := f.ignored[file.name]; f.s.before[file.name] || ignored {
			continue
		}
		h, err := readHeader(root, file.name)
		why := ""
		switch {
		case errors.Is(err, errNoHeader):
			continue
		case errors.Is(err, errBadHeader):
			why = errBadHeader.Error()
		case err != nil:
			// Transient (open-file limits, permissions, the file vanished or
			// changed while opening): read it again on its next write.
			if len(f.unread) < maxIgnored {
				f.unread[file.name] = "cannot read it: " + err.Error()
			}
			f.reportOnce("Cannot read new Droid session file " + printable(filepath.Join(st.dir, file.name)) + " (read again on its next write): " + err.Error())
			continue
		case h.worker():
			why = "it is a Worker's session"
		case !slices.Contains(dirs, filepath.Clean(h.CWD)):
			why = "it ran in " + printable(h.CWD) + ", not " + f.s.Dir
		}
		delete(f.unread, file.name)
		if why != "" {
			if len(f.ignored) < maxIgnored {
				f.ignored[file.name] = why
			}
			f.reportOnce("Skipping new Droid session file " + printable(filepath.Join(st.dir, file.name)) + ": " + why + ".")
			continue
		}
		found = append(found, file.name)
		ids[file.name] = h.ID
	}
	switch len(found) {
	case 0:
		return false
	case 1:
		f.s.name, f.s.File, f.s.ID = found[0], filepath.Join(st.dir, found[0]), ids[found[0]]
		return true
	}
	f.ambiguous = true
	slices.Sort(found)
	f.refuse(": " + printable(strings.Join(found, " and ")) + " appeared together in " + st.dir +
		"; another droid runs in this folder, so neither is streamed. Stream one with 'entire stream attach droid:<id>'.")
	return false
}

// start starts the stream once the file exists and has its header, if the
// header names the expected session (when known) and a cwd inside the
// checkout. A failure is reported once and retried on the file's next
// write.
func (f *follower) start() {
	if f.s.name == "" && !f.discover() {
		return
	}
	st, name, file := f.s.store, f.s.name, f.s.File
	ok, h, err := st.present(name)
	switch {
	case errors.Is(err, ErrNotRegular):
		f.refuse(" file " + file + ": it is a symbolic link or not a regular file.")
		return
	case !ok && err == nil:
		return // not written yet, or being renamed over: its creation wakes it
	case errors.Is(err, errNoHeader):
		return // Droid is (re)writing it: the rest of the line wakes it
	case errors.Is(err, errBadHeader):
		f.refuse(" file " + file + ": " + errBadHeader.Error() + ".")
		return
	case err != nil:
		f.refuse(" file " + file + ": " + err.Error())
		return
	case f.s.ID != "" && h.ID != f.s.ID:
		f.refuse(" file " + file + ": its header names session " + h.ID + ", not " + f.s.ID + ".")
		return
	case h.worker():
		f.refuse(" file " + file + ": it is a Worker's session, which streams with its parent (not yet supported).")
		return
	case !newCheckout(f.cfg.Repo).contains(h.CWD):
		f.refuse(" " + h.ID + " (" + file + "): it ran in " + printable(h.CWD) + ", outside " + f.cfg.Repo + ".")
		return
	}
	tr := sessionsource.Transcript{
		SessionID:  h.ID,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewDroidAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
		// Droid rewrites line 1 in place, and may rename a copy over it.
		RewritesInPlace: true,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + h.ID + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess, f.id = started, h.ID
	f.cfg.Report("Streaming Droid session " + h.ID)
}

// seen lists the new files discover set aside or could not read, with
// why: at most three, sorted.
func (f *follower) seen() string {
	var names []string
	for name := range f.ignored {
		names = append(names, name)
	}
	for name := range f.unread {
		names = append(names, name)
	}
	slices.Sort(names)
	var list []string
	for _, name := range names[:min(len(names), 3)] {
		why, ok := f.ignored[name]
		if !ok {
			why = f.unread[name]
		}
		list = append(list, printable(name)+" ("+why+")")
	}
	more := ""
	if len(names) > 3 {
		more = fmt.Sprintf(", and %d more", len(names)-3)
	}
	return "Seen: " + strings.Join(list, ", ") + more + "."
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
// none: its file was refused, none of the new files was it, or it was
// never written), then flushes its last events and session.close within
// cfg.FinalFlush (stop, deferred, stops it).
func (f *follower) finish() {
	what := "Droid session file " + f.s.File
	if f.s.name == "" {
		what = "The new Droid session's file"
	}
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report(what + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil && f.s.name == "" && len(f.ignored)+len(f.unread) > 0:
		f.cfg.Report("None of the new files of " + f.s.store.dir + " was the new Droid session's; nothing was streamed. " + f.seen())
		return
	case f.sess == nil:
		f.cfg.Report(what + " was not written; nothing was streamed.")
		return
	}
	f.sess.Ended()
	f.flush()
	f.cfg.Report("Droid session " + f.id + " ended")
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
			f.cfg.Report(fmt.Sprintf("Droid session %s: its last events were not all sent: %v", f.id, err))
		}
	case <-ctx.Done():
		if f.ctx.Err() != nil { // Follow's ctx ended: stopped, not timed out
			f.cfg.Report(fmt.Sprintf("Stopped sending the last events of Droid session %s; the stream stays open.", f.id))
			return
		}
		f.cfg.Report(fmt.Sprintf("Gave up sending the last events of Droid session %s after %v; the stream stays open.", f.id, f.cfg.FinalFlush))
	}
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}

// printable is s for a report, quoted when it holds a control or other
// unprintable character: names and the header's cwd come from files in
// Droid's folder, and a report goes to the terminal and the run log as is.
func printable(s string) string {
	if strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
		return strconv.Quote(s)
	}
	return s
}
