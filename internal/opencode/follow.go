package opencode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const (
	defaultFinalFlush = 5 * time.Second
	// minGap is the least time between two runs of opencode: a change
	// sooner waits for it.
	minGap = time.Second
	// poll is how often the database's files are compared with how they
	// were after the last run (a stat, no opencode run), should a change
	// not be notified.
	poll = 2 * time.Second
	// active is how long after an export that changed something the session
	// is exported every poll, changed database or not: a write OpenCode made
	// while opencode ran is taken for the run's own, and must not wait for
	// the session's next change.
	active = 10 * time.Second
	// maxReported bounds the status lines remembered as said.
	maxReported = 256
	// hurryRuns is how long after Config.Hurry opencode's runs may go on;
	// hurryClose is when, after it, the session must be closed: within the
	// 5 s the entire CLI waits after a Ctrl-C before it kills this process
	// (cmd/entire/cli/plugin.go's pluginCancelGrace).
	hurryRuns  = 3 * time.Second
	hurryClose = 4500 * time.Millisecond
	// minFlush is the least final flush a hurried end allows itself.
	minFlush = 500 * time.Millisecond
)

// errCut is a run of opencode cut short by Config.Hurry.
var errCut = errors.New("cut short: the stream had to close (Ctrl-C)")

// dbFiles are the names of the database files whose changes mean a
// session may have changed: the database and its write-ahead log. The
// shared-memory index (-shm) changes on reads too.
func dbFiles(db string) []string {
	name := filepath.Base(db)
	return []string{name, name + "-wal"}
}

// NotStreaming starts every Report line that means Follow refused the
// session or could not tell which new session is it, or that its last
// changes were not exported; the command keeps those lines for its summary.
const NotStreaming = "Not streaming OpenCode session"

// Follow streams session s until ctx ends (the stream is stopped and stays
// open) or end is closed (once the database settled, the session is
// exported a last time, ended and flushed within Config.FinalFlush).
//
// Each change of OpenCode's database (a notification, debounced, or a
// change of its files' sizes or times seen every 2 s) runs `opencode export`
// at most once a second, and appends to the session's log the messages that
// changed, redacted, and a drop line for those it no longer has; an export
// that changed something is followed by one more, so a change made while
// it ran isn't left waiting for the next. opencode itself touches the
// database, so a change it made (its files as they were when it exited) is
// not taken for one of the session's; a change of the session's made while
// opencode ran looks the same, so an export that changed nothing while the
// database changed under it is confirmed by one more, and for 10 s after an
// export that changed something the session is exported every 2 s whatever
// the database shows.
// An export that fails is reported and tried again on the next change;
// until one doesn't, the session's log is marked (List's ExportFailed).
//
// For a new session (Expect), each change first runs `opencode session
// list`: the one new session that ran in s.Dir is it; two at once are both
// refused, and new ones elsewhere are reported once and never streamed. A
// nil end never closes. It returns an error only when the file watch
// fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	return followWith(ctx, cfg, s, sessions, end, realClock{}, watchDatabase, nil)
}

// clock is the time Follow keeps: realClock, or a test's, run by hand.
type clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
	// Ticker ticks every d until stop is called.
	Ticker(d time.Duration) (ticks <-chan time.Time, stop func())
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
func (realClock) Ticker(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// watcher is what Follow needs of trigger.FileWatch.
type watcher interface {
	Events() <-chan trigger.Event
	Errors() <-chan error
	Settle()
	Settled() <-chan struct{}
	Close() error
}

// watchDatabase watches database file db and its write-ahead log, in their
// folder.
func watchDatabase(db string) (watcher, error) {
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return nil, fmt.Errorf("opencode: %w", err)
	}
	names := dbFiles(db)
	if err := watch.Watch(&trigger.Folder{Home: filepath.Dir(db)}, func(n string) bool { return slices.Contains(names, n) }); err != nil {
		_ = watch.Close()
		return nil, fmt.Errorf("opencode: watch OpenCode's database: %w", err)
	}
	return watch, nil
}

// followWith is Follow, keeping time with clk and watching the database
// with watch. busy, when not nil, is told when a look that runs opencode
// starts and once it is done (its time and fingerprint taken): a test steps
// clk only between looks.
func followWith(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}, clk clock, watch func(db string) (watcher, error), busy func(bool)) error {
	if !s.found {
		return errors.New("opencode: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	db := cfg.database()
	w, err := watch(db)
	if err != nil {
		return err
	}
	defer func() { _ = w.Close() }()
	runs, cut := context.WithCancel(ctx)
	defer cut()
	f := &follower{ctx: ctx, runs: runs, cfg: cfg, clock: clk, starter: sessions, s: s, reported: map[string]bool{}, db: db, busy: busy}
	defer f.stop()
	// A hurry cuts opencode's runs hurryRuns later, even one running then:
	// the loop waits for a run, so the hurry is this goroutine's, which
	// tells the loop when it came (hurried) and cuts the runs.
	returned := make(chan struct{})
	defer close(returned)
	if cfg.Hurry != nil {
		hurried := make(chan time.Time, 1)
		f.hurry = hurried
		go func(hurry <-chan struct{}, hurried chan<- time.Time) {
			select {
			case <-hurry:
				hurried <- clk.Now()
			case <-returned:
				return
			}
			select {
			case <-clk.After(hurryRuns):
				cut()
			case <-returned:
			}
		}(cfg.Hurry, hurried)
	}
	f.look(true)
	if f.sess == nil && !f.refused {
		if s.ID == "" {
			f.cfg.Report("Waiting for the new OpenCode session in " + s.Dir)
		} else {
			f.cfg.Report("Waiting for OpenCode session " + s.ID)
		}
	}
	ticks, stopTicks := clk.Ticker(poll)
	defer stopTicks()
	var due <-chan time.Time
	arm := func() {
		if due == nil && !f.ending {
			due = clk.After(max(0, f.last.Add(minGap).Sub(clk.Now())))
		}
	}
	for {
		if f.again {
			arm()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end, f.ending, due = nil, true, nil
			if f.hurried() {
				return f.finalLook()
			}
			w.Settle()
		case at := <-f.hurry:
			f.hurry, f.hurriedAt = nil, at
			if f.ending {
				return f.finalLook()
			}
		case ev := <-w.Events():
			if ev.Folder == nil {
				f.cfg.Report("File notifications overflowed; checking OpenCode's database again.")
			}
			if !f.ending {
				arm()
			}
		case <-ticks:
			if !f.ending {
				if clk.Now().Before(f.activeUntil) {
					f.again = true
				}
				arm()
			}
		case <-due:
			due = nil
			if !f.ending {
				f.look(f.again)
			}
		case <-w.Settled():
			return f.finalLook()
		case err := <-w.Errors():
			return fmt.Errorf("opencode: %w", err)
		}
	}
}

type follower struct {
	ctx       context.Context
	runs      context.Context // ctx, cut short by a hurry: opencode's runs
	cfg       Config
	clock     clock
	starter   Starter
	s         Session // ID is set once a new session is found
	reported  map[string]bool
	refused   bool       // the session was refused (see the reports)
	ambiguous bool       // two new sessions appeared at once: none is streamed
	ending    bool       // end was closed
	busy      func(bool) // followWith's; nil but in tests

	db    string    // OpenCode's database file (Config.Database)
	print string    // the database files as the last opencode run left them
	last  time.Time // when the last opencode run ended
	again bool      // the last export changed something: export once more
	// confirming: the next export confirms one that changed nothing while
	// the database changed under it.
	confirming bool
	// activeUntil is when the session stops being exported every poll
	// (active after an export that changed something).
	activeUntil time.Time
	failed      bool      // the last export failed
	hurriedAt   time.Time // when Config.Hurry closed; zero until then
	// hurry gives hurriedAt once Config.Hurry closed; nil once taken (or
	// with no Config.Hurry).
	hurry <-chan time.Time

	sess sessionsource.Session
	log  *sessionLog
}

// reportOnce reports msg the first time it is seen (bounded).
func (f *follower) reportOnce(msg string) {
	if f.reported[msg] {
		return
	}
	if len(f.reported) >= maxReported {
		clear(f.reported)
	}
	f.reported[msg] = true
	f.cfg.Report(msg)
}

func (f *follower) refuse(msg string) {
	f.refused = true
	f.reportOnce(NotStreaming + msg)
}

// fingerprint is the database files' sizes and times (a stat each, never
// read): a change of OpenCode's shows in it.
func (f *follower) fingerprint() string {
	var b strings.Builder
	for _, name := range dbFiles(f.db) {
		info, err := os.Lstat(filepath.Join(filepath.Dir(f.db), name))
		if err != nil {
			b.WriteString("-;")
			continue
		}
		fmt.Fprintf(&b, "%d@%d;", info.Size(), info.ModTime().UnixNano())
	}
	return b.String()
}

// look exports the session when the database changed since the last
// opencode run (always when force): it finds a new session first, starts
// the stream, appends what changed to the log and wakes the stream.
func (f *follower) look(force bool) {
	if f.ambiguous || !force && f.fingerprint() == f.print {
		return
	}
	if f.busy != nil {
		f.busy(true)
		defer f.busy(false) // after the time and fingerprint below
	}
	confirming := f.confirming
	f.again, f.confirming = false, false
	defer func() { f.print, f.last = f.fingerprint(), f.clock.Now() }()
	if f.s.ID == "" && !f.discover() {
		return
	}
	if f.sess == nil && !f.start() {
		return
	}
	before := f.fingerprint()
	exported, err := export(f.runs, f.cfg, f.s.ID)
	if err == nil {
		var changed, drops int
		changed, drops, err = f.log.update(exported)
		switch {
		case changed+drops > 0:
			f.again, f.activeUntil = true, f.clock.Now().Add(active)
			f.sess.Changed()
		case !confirming && f.fingerprint() != before:
			// The database changed while opencode ran: its own touch, or
			// a write the export may have missed. Export once more; that
			// export's own touch asks for no other.
			f.again, f.confirming = true, true
		}
	}
	if f.ctx.Err() != nil && err != nil {
		return // stopped: not a failure of the export
	}
	if f.runs.Err() != nil && err != nil {
		err = errCut
	}
	f.failed = err != nil
	if err != nil {
		f.reportOnce("Cannot export OpenCode session " + f.s.ID + " (tried again on its next change): " + err.Error())
	}
	if markErr := f.log.markFailed(f.failed); markErr != nil {
		f.reportOnce("OpenCode session " + f.s.ID + ": " + markErr.Error())
	}
}

// discover looks for a new session among OpenCode's sessions: the one not
// known before that ran in s.Dir. Others new elsewhere are reported once;
// two in s.Dir are refused for good.
func (f *follower) discover() bool {
	all, err := sessions(f.runs, f.cfg)
	if err != nil {
		if f.ctx.Err() == nil {
			f.reportOnce("Cannot list OpenCode's sessions (tried again on the next change): " + err.Error())
		}
		return false
	}
	here := sameDir(f.s.Dir)
	var found []string
	for _, s := range all {
		switch {
		case f.s.known[s.ID]:
		case here(s.Directory):
			found = append(found, s.ID)
		default:
			f.s.known[s.ID] = true
			f.reportOnce("Skipping new OpenCode session " + s.ID + ": it runs in " + s.Directory + ", not " + f.s.Dir + ".")
		}
	}
	switch len(found) {
	case 0:
		return false
	case 1:
		f.s.ID = found[0]
		return true
	}
	slices.Sort(found)
	f.ambiguous = true
	f.refuse(": " + strings.Join(found, " and ") + " appeared together in " + f.s.Dir +
		"; another opencode runs in this folder, so neither is streamed. Stream one with 'entire stream attach opencode:<id>'.")
	return false
}

// start starts the stream of the session's log, creating the log first
// (the stream's lock, taken when it opens, keeps a second writer away),
// then opens the log to append to it. A failure is reported and tried again
// on the next change.
func (f *follower) start() bool {
	id, repo := f.s.ID, f.cfg.Repo
	if err := createLog(repo, id); err != nil {
		f.refuse(" " + id + " (tried again on the next change): " + err.Error())
		return false
	}
	tr := sessionsource.Transcript{
		SessionID:  id,
		Agent:      AgentName,
		CWD:        repo,
		NewAdapter: func() sessionsource.Adapter { return newAdapter() },
		Open:       func() (*os.File, error) { return openLogRead(repo, id) },
		Edits:      editNaming(repo, f.s.Dir),
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + id + ": cannot start its stream (tried again on the next change): " + err.Error())
		return false
	}
	log, err := openLog(repo, id)
	if err != nil {
		started.Stop()
		f.refuse(" " + id + " (tried again on the next change): " + err.Error())
		return false
	}
	f.sess, f.log = started, log
	f.cfg.Report("Streaming OpenCode session " + id)
	f.cfg.Report("Its messages, redacted, are logged to " + logPath(f.cfg, id))
	return true
}

// hurried says Config.Hurry closed, taking its time if it came while the
// loop wasn't looking (during the last export after the settle).
func (f *follower) hurried() bool {
	if f.hurriedAt.IsZero() {
		select {
		case at := <-f.hurry:
			f.hurry, f.hurriedAt = nil, at
		default:
		}
	}
	return !f.hurriedAt.IsZero()
}

// finalLook exports the session a last time, then ends and flushes it.
func (f *follower) finalLook() error {
	f.look(true)
	f.finish()
	return nil
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report("The OpenCode session was refused (see above); nothing was streamed.")
		return
	case f.sess == nil && f.s.ID == "":
		f.cfg.Report("No new OpenCode session appeared in " + f.s.Dir + "; nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report("OpenCode session " + f.s.ID + " could not be exported (see above); nothing was streamed.")
		return
	}
	name := "OpenCode session " + f.s.ID
	if f.failed {
		f.cfg.Report(NotStreaming + " " + f.s.ID + "'s last changes: its last export failed (see above).")
	}
	flush := f.cfg.FinalFlush
	if f.hurried() {
		left := f.hurriedAt.Add(hurryClose).Sub(f.clock.Now())
		flush = min(flush, max(left, minFlush))
	}
	sessionsource.End(f.ctx, flush, f.cfg.Report, name, []sessionsource.Named{{Name: name, Session: f.sess}})
	f.cfg.Report(name + " ended")
}

// stop stops the stream if it started (ended or not), and closes the log.
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
	if f.log != nil {
		f.log.close()
		f.log = nil
	}
}
