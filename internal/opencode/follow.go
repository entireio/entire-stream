package opencode

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/cli/transcript"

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
	// stuckAfter is how long a subagent's unfinished work or running
	// launch keeps it exported on every change with nothing changing in
	// it: a crashed or aborted session can show either for good.
	stuckAfter = 5 * time.Minute
	// stuckEvery is how often a stuck subagent is exported while the
	// database changes.
	stuckEvery = time.Minute
	// maxReported bounds the status lines remembered as said.
	maxReported = 256
)

// maxChildren caps the subagent sessions followed for one root session,
// as claude's maxSubagentSessions. A variable for TestFollowCapsSubagents.
var maxChildren = 256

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
	f := &follower{claimed: cfg.Claimed && s.ID != "", ctx: ctx, cfg: cfg, clock: clk, starter: sessions, s: s, reported: map[string]bool{}, db: db, busy: busy, child: map[string]*tracked{}, skipped: map[string]bool{}, unstarted: map[string]string{}}
	defer f.stop()
	f.look(true)
	if f.root == nil && !f.refused {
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
		if f.wantsAgain() {
			arm()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end, f.ending, due = nil, true, nil
			w.Settle()
		case ev := <-w.Events():
			if ev.Folder == nil {
				f.cfg.Report("File notifications overflowed; checking OpenCode's database again.")
			}
			if !f.ending {
				arm()
			}
		case <-ticks:
			if !f.ending {
				now := clk.Now()
				f.each(func(t *tracked) {
					if wake(t, now) {
						t.again = true
					}
				})
				arm()
			}
		case <-due:
			due = nil
			if !f.ending {
				f.look(false)
			}
		case <-w.Settled():
			f.look(true)
			f.finish()
			return nil
		case err := <-w.Errors():
			return fmt.Errorf("opencode: %w", err)
		}
	}
}

type follower struct {
	ctx       context.Context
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

	root *tracked // the session, once its stream started
	// first: the root's export that start ran before its stream
	// (prefill), for the look that started it to take; nil once taken.
	first *firstExport
	// claimed: Config.Claimed, for a session given by ID (not discovered).
	claimed bool
	// prefilled: what start's prefills wrote to the root's log while its
	// stream could not start, for the stream that does to count.
	prefilled int

	children []*tracked          // the root's subagents followed, in the order found
	child    map[string]*tracked // children by OpenCode session ID
	skipped  map[string]bool     // subagents refused for good (said once)
	// unstarted are the subagents named or seeded whose export or start
	// failed and that have not started since, with why, for the closing
	// summary.
	unstarted map[string]string
	looks     int // looks run, for tracked.looked

	// recheck: an export saw the database change under it; the next look
	// is one of changes, its exports confirming ones.
	recheck    bool
	confirmAll bool // this look's exports are confirming ones
}

// tracked is a session the follower exports and streams: the root
// session, or a subagent of it.
type tracked struct {
	at     place  // its log
	stream string // its stream's session ID
	parent string // its ParentSessionID; "" for the root

	launcher string // the OpenCode session that launched it; "" for the root
	// looked is the follower's look in which it was last exported (one
	// export a look).
	looked int
	// parts are the task parts of its last export: a part not among them
	// is a new launch, which re-activates the subagent it names.
	parts map[string]bool

	sess sessionsource.Session
	log  *sessionLog

	again bool // its last export changed something: export once more
	// confirming: its next export confirms one that changed nothing while
	// the database changed under it.
	confirming bool
	// activeUntil is when it stops being exported every poll (active after
	// an export that changed something).
	activeUntil time.Time
	failed      bool // its last export failed
	// prefilled: messages and drop lines written to its log before its
	// stream started (prefill), counted as its first export's changes.
	prefilled int

	// A subagent's activity (see due):
	calling    bool      // a call of its launcher's naming it is pending or running
	unfinished bool      // its last export shows work not done
	changedAt  time.Time // its last export that changed something, or when it was found
	slowAt     time.Time // its last export while stuck
	final      bool      // exported since it was last active
}

func (t *tracked) id() string { return t.at.id }

// what names t in reports: "OpenCode session <id>" for the root,
// "OpenCode subagent <id>" for a subagent.
func (t *tracked) what() string {
	if t.parent != "" {
		return "OpenCode subagent " + t.id()
	}
	return "OpenCode session " + t.id()
}

// isActive is whether subagent t is exported on every change at now:
// within the window of its last change, or while a call launching it runs
// or its own export shows work not done, for at most stuckAfter with
// nothing changing in it.
func isActive(t *tracked, now time.Time) bool {
	return now.Before(t.activeUntil) || (t.calling || t.unfinished) && now.Sub(t.changedAt) < stuckAfter
}

// due is whether subagent t is exported by a look at now; changed: the
// database changed, or the look is forced (the end's); ending: the look is
// the end's, which exports a stuck one whatever its last export's time, so
// its last changes are not lost.
func due(t *tracked, now time.Time, changed, ending bool) bool {
	switch {
	case t.again:
		return true
	case isActive(t, now):
		return changed
	case t.failed:
		return changed // retried on the next change, not on a poll
	case !t.final:
		return true // its final export, since it was last active
	case t.calling || t.unfinished: // stuck
		return changed && (ending || now.Sub(t.slowAt) >= stuckEvery)
	}
	return false
}

// wake is whether a poll at now asks for t's export: within the window of
// its last change (the root's rule, every session's), or, for a subagent,
// its final export once it is inactive. A failed one waits for a change.
func wake(t *tracked, now time.Time) bool {
	if now.Before(t.activeUntil) {
		return true
	}
	return t.parent != "" && !t.final && !t.failed && !isActive(t, now)
}

// exported notes subagent t's export at now: its final one when it is no
// longer active, the time of it when it is stuck. It must be called after
// the export's changes are taken (activeUntil, changedAt updated), or an
// export that changed something would count as the final one.
func exported(t *tracked, now time.Time) {
	if isActive(t, now) {
		t.final = false
		return
	}
	t.final = true
	if t.calling || t.unfinished {
		t.slowAt = now
	}
}

// each calls fn for every tracked session: the root, then its
// subagents in the order found.
func (f *follower) each(fn func(*tracked)) {
	if f.root != nil {
		fn(f.root)
	}
	for _, c := range f.children {
		fn(c)
	}
}

// wantsAgain is whether a tracked session asks for another export.
func (f *follower) wantsAgain() bool {
	again := false
	f.each(func(t *tracked) { again = again || t.again })
	return again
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

// look exports when the database changed since the last opencode run, or
// a session asks for another export (force: always): it finds a new
// session first and starts its stream, then exports it (a claimed
// session's first export, prefill, ran before its stream started: the
// look takes that one).
func (f *follower) look(force bool) {
	changed := f.fingerprint() != f.print || f.recheck
	if f.ambiguous || !force && !changed && !f.wantsAgain() {
		return
	}
	f.confirmAll, f.recheck = f.recheck, false
	f.looks++
	started := f.clock.Now()
	if f.busy != nil {
		f.busy(true)
		defer f.busy(false) // after the time and fingerprint below
	}
	defer func() { f.print, f.last = f.fingerprint(), f.clock.Now() }()
	if f.s.ID == "" && !f.discover() {
		return
	}
	if f.root == nil && !f.start() {
		return
	}
	switch {
	case f.first != nil:
		e := f.first
		f.first = nil
		f.takeExport(f.root, e.data, e.err, e.before)
	case force || changed || f.root.again:
		f.exportTracked(f.root)
	}
	// Each child once a look; children found meanwhile join as the list is
	// walked.
	for i := 0; i < len(f.children); i++ { //nolint:intrange // the list grows as it is walked
		if c := f.children[i]; c.looked != f.looks && due(c, f.clock.Now(), force || changed, f.ending) {
			f.exportTracked(c)
		}
	}
	if f.ending {
		f.exportFinished(started.Add(f.cfg.FinalFlush))
	}
}

// exportFinished exports once more, on the end's look, each subagent the
// look did not export (a finished one), so that a change made in it with
// no new call naming it (the user switched into it, prompted it or
// reverted in it) is not lost. It exports until deadline (FinalFlush after
// the look began) and says how many were left.
func (f *follower) exportFinished(deadline time.Time) {
	left := 0
	for i := 0; i < len(f.children); i++ { //nolint:intrange // the list grows as it is walked
		c := f.children[i]
		switch {
		case c.looked == f.looks:
		case f.ctx.Err() != nil || !f.clock.Now().Before(deadline):
			left++
		default:
			f.exportTracked(c)
		}
	}
	if left > 0 && f.ctx.Err() == nil {
		f.cfg.Report(fmt.Sprintf("%s %s's %d finished subagents' later changes, if any: the end's %v ran out before they were exported again.",
			NotStreaming, f.root.id(), left, f.cfg.FinalFlush))
	}
}

// exportTracked exports t and takes the export (take).
func (f *follower) exportTracked(t *tracked) {
	before := f.fingerprint()
	data, err := export(f.ctx, f.cfg, t.id())
	f.takeExport(t, data, err, before)
}

// takeExport takes an export of t run this look (exportTracked, or
// start's prefill); before is the database's fingerprint before it ran.
func (f *follower) takeExport(t *tracked, data []byte, err error, before string) {
	confirming := t.confirming || f.confirmAll
	t.again, t.confirming = false, false
	t.looked = f.looks
	f.take(t, data, err, confirming, before)
}

// firstExport is the root's export that start ran before opening its
// stream (prefill).
type firstExport struct {
	data   []byte
	err    error
	before string // the database's fingerprint before it ran
}

// prefill, for a session the caller claimed (Config.Claimed), exports the
// root p and writes it to p's log before its stream starts, so the stream
// starts with the conversation so far. It returns the export for the look
// to take (reports, subagents, the wake), and how many messages and drop
// lines it wrote, which that take counts as its changes. Nothing is
// written for an export that failed or a log it can't write: take reports
// or writes them, and the stream starts on the log as it was (so a first
// Flush can then resolve on session.open alone: follow-up 174).
func (f *follower) prefill(p place) (*firstExport, int) {
	if !f.claimed {
		return nil, 0
	}
	e := &firstExport{before: f.fingerprint()}
	e.data, e.err = export(f.ctx, f.cfg, p.id)
	if e.err != nil {
		return e, 0
	}
	lines, err := transcript.OpenCodeSnapshotLines(e.data)
	if err != nil {
		return e, 0
	}
	if err := createLog(f.cfg.Repo, p); err != nil {
		return e, 0
	}
	l, err := openLog(f.cfg.Repo, p)
	if err != nil {
		return e, 0
	}
	defer l.close()
	changed, drops, err := l.updateLines(lines)
	if err != nil {
		return e, 0
	}
	return e, changed + drops
}

// take appends what changed in export data (err: it failed) to t's log and
// wakes its stream; before is the database's fingerprint before the export
// ran.
func (f *follower) take(t *tracked, data []byte, err error, confirming bool, before string) {
	var lines [][]byte
	if err == nil {
		// An export it can't read, or a log it can't write, changes
		// nothing (0, 0), and a database changed under it still asks for
		// the confirming export.
		var changed, drops int
		var perr error
		lines, perr = transcript.OpenCodeSnapshotLines(data)
		if perr != nil {
			err = fmt.Errorf("read the export: %w", perr)
		} else {
			changed, drops, err = t.log.updateLines(lines)
			if err == nil {
				changed += t.prefilled // written by prefill: its changes
			}
			t.prefilled = 0
		}
		switch {
		case changed+drops > 0:
			t.again, t.activeUntil = true, f.clock.Now().Add(active)
			t.changedAt = f.clock.Now()
			t.sess.Changed()
		case !confirming && f.fingerprint() != before:
			// The database changed while opencode ran: its own touch, or
			// a write the export may have missed. Export once more; that
			// export's own touch asks for no other.
			t.again, t.confirming = true, true
			f.recheck = true
		}
	}
	if f.ctx.Err() != nil && err != nil {
		return // stopped: not a failure of the export
	}
	t.failed = err != nil
	if err != nil {
		f.reportOnce("Cannot export " + t.what() + " (tried again on its next change): " + err.Error())
	}
	if markErr := t.log.markFailed(t.failed); markErr != nil {
		f.reportOnce(t.what() + ": " + markErr.Error())
	}
	if err == nil {
		if t.parent != "" {
			t.unfinished = unfinished(lines)
			exported(t, f.clock.Now())
		}
		f.adopt(t, lines)
	}
}

// discover looks for a new session among OpenCode's sessions: the one not
// known before that ran in s.Dir. Others new elsewhere are reported once;
// two in s.Dir are refused for good.
func (f *follower) discover() bool {
	all, err := sessions(f.ctx, f.cfg)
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
		"; another opencode runs in this folder, so neither is streamed. To stream one, quit it and run 'entire stream opencode -- --session <id>'.")
	return false
}

// start tracks the session found as the root: for a claimed one it first
// writes its export to the log (prefill), left in f.first for the look to
// take; then it opens it (open) and says so. A failure is reported (not
// when stopped) and tried again on the next change.
func (f *follower) start() bool {
	t := &tracked{at: place{id: f.s.ID}, stream: f.s.ID}
	first, prefilled := f.prefill(t.at)
	f.prefilled += prefilled // kept until a stream starts: a failed start's prefill still wrote
	if err := f.open(t); err != nil {
		if f.ctx.Err() != nil {
			return false // stopped (Ctrl-C during prefill's export): not a refusal
		}
		f.refuse(" " + t.id() + err.Error())
		return false
	}
	t.prefilled, f.prefilled = f.prefilled, 0
	f.root, f.first = t, first
	f.cfg.Report("Streaming OpenCode session " + t.id())
	f.cfg.Report("Its messages, redacted, are logged to " + logPath(f.cfg, t.id()))
	f.seed()
	return true
}

// refusal starts a report of the root's subagent child not streamed.
func (f *follower) refusal(child string) string {
	return NotStreaming + " " + f.root.id() + "'s subagent " + child
}

// adopt follows the subagents launcher l's export (lines) names: one not
// followed yet is started (follow); a call not in l's last export (a new
// launch, one reusing a subagent through task_id with its call maybe
// completed already) makes its subagent active again, as a change does
// (but in l's first export, a resume's, which exports it once); which of
// l's subagents are being launched is noted (calling).
func (f *follower) adopt(l *tracked, lines [][]byte) {
	calling, parts := map[string]bool{}, map[string]bool{}
	for _, c := range launches(lines) {
		parts[c.part] = true
		if c.running() {
			calling[c.child] = true
		}
		t := f.child[c.child]
		if t == nil {
			f.follow(l, c.child) // exports it: nothing more this look
			continue
		}
		if !l.parts[c.part] {
			t.again, t.final = true, false
			if l.parts != nil { // not l's first export (a resume's: exported once)
				// Active again, as after a change: its later work is
				// exported on changes, not taken for a stuck one's.
				now := f.clock.Now()
				t.changedAt, t.activeUntil = now, now.Add(active)
			}
		}
	}
	l.parts = parts
	for _, c := range f.children {
		if c.launcher == l.id() {
			c.calling = calling[c.id()]
		}
	}
}

// follow starts following subagent child, which launcher l's export names.
// In order:
//  1. Within the cap and with an ID entire-api takes, it is exported.
//  2. Its export must name l as its parent (one it can't read fails, as a
//     failed export does: it is no refusal).
//  3. Its .parent is written, its log created and its stream started.
//  4. The export is taken.
//
// A refusal is said once and the subagent is never followed. A failed
// export or start is said once and tried again when l names it again; a
// failed export leaves no file, a failed start can leave its .parent (and
// its log), from which a resume starts it (seed). One never started is
// said again in the closing summary (finish).
func (f *follower) follow(l *tracked, child string) {
	if f.skipped[child] {
		return
	}
	stream, ok := childStreamID(f.root.id(), child)
	switch {
	case !ValidID(child):
		f.skip(child, f.refusal(fmt.Sprintf("%.40q", child))+": not an OpenCode session ID.")
		return
	case child == f.root.id():
		f.skip(child, f.refusal(child)+": it is the session itself.")
		return
	case !ok:
		f.skip(child, fmt.Sprintf("%s: its stream ID would pass entire-api's %d characters.", f.refusal(child), maxStreamID))
		return
	case len(f.children) >= maxChildren:
		f.skip(child, fmt.Sprintf("%s: the limit is %d subagents a session.", f.refusal(child), maxChildren))
		return
	}
	before := f.fingerprint()
	data, err := export(f.ctx, f.cfg, child)
	if err != nil {
		if f.ctx.Err() == nil {
			f.unstarted[child] = "its export failed"
			f.reportOnce("Cannot export OpenCode subagent " + child + " (tried again when it is named again): " + err.Error())
		}
		return
	}
	p, err := exportParent(data)
	if err != nil {
		f.unstarted[child] = "its export could not be read"
		f.reportOnce("Cannot export OpenCode subagent " + child + " (tried again when it is named again): " + err.Error())
		return
	}
	if p != l.id() {
		f.skip(child, fmt.Sprintf("%s: it names %.40q as its parent, not %s.", f.refusal(child), p, l.id()))
		return
	}
	t := &tracked{at: place{root: f.root.id(), id: child}, stream: stream, parent: l.stream, launcher: l.id(), changedAt: f.clock.Now(), looked: f.looks}
	if err := writeParent(f.cfg.Repo, t.at, t.parent); err != nil {
		f.unstarted[child] = "it could not be started"
		f.reportOnce("Cannot follow OpenCode subagent " + child + " (tried again when it is named again): " + err.Error())
		return
	}
	if !f.startChild(t) {
		return
	}
	f.take(t, data, nil, false, before)
}

// startChild opens subagent t and adds it to the children. A failure is
// said once as a retry (never as a stream that stopped, which a later start
// could not undo) and noted for the closing summary (unstarted).
func (f *follower) startChild(t *tracked) bool {
	if err := f.open(t); err != nil {
		if f.ctx.Err() == nil {
			f.unstarted[t.id()] = "it could not be started"
			f.reportOnce("Cannot stream OpenCode subagent " + t.id() + " yet" + err.Error())
		}
		return false
	}
	f.children = append(f.children, t)
	f.child[t.id()] = t
	delete(f.unstarted, t.id())
	f.cfg.Report("Streaming OpenCode subagent " + t.id() + " of " + t.launcher)
	return true
}

// skip refuses subagent child for good, saying msg once.
func (f *follower) skip(child, msg string) {
	f.skipped[child] = true
	delete(f.unstarted, child)
	f.reportOnce(msg)
}

// seed starts the subagents an earlier run followed (listChildren), each
// with the parent its .parent holds, so that its session.open is the
// first run's. One whose launching call was undone since is still
// streamed and closed with the root. One whose .parent names no session
// of the root's, or that passes the cap or the ID length, is said once
// and skipped. One whose start fails is said once, tried again when a
// launcher names it, and named in the closing summary until it starts.
// Each is exported on the first look (not yet final): one export per
// subagent on a resume.
func (f *follower) seed() {
	ids, err := listChildren(f.cfg.Repo, f.root.id())
	if err != nil {
		f.reportOnce("Cannot list OpenCode session " + f.root.id() + "'s subagents: " + err.Error())
		return
	}
	for _, id := range ids {
		if f.child[id] != nil {
			continue
		}
		if id == f.root.id() {
			f.skip(id, f.refusal(id)+": it is the session itself.")
			continue
		}
		stream, ok := childStreamID(f.root.id(), id)
		if !ok {
			f.skip(id, fmt.Sprintf("%s: its stream ID would pass entire-api's %d characters.", f.refusal(id), maxStreamID))
			continue
		}
		if len(f.children) >= maxChildren {
			f.skip(id, fmt.Sprintf("%s: the limit is %d subagents a session.", f.refusal(id), maxChildren))
			continue
		}
		at := place{root: f.root.id(), id: id}
		parent, err := readParent(f.cfg.Repo, at)
		launcher, valid := launcherOf(f.root.id(), parent)
		if err != nil || !valid || launcher == id {
			f.skip(id, f.refusal(id)+": its saved parent is unreadable or not one of the session's.")
			continue
		}
		f.startChild(&tracked{at: at, stream: stream, parent: parent, launcher: launcher, changedAt: f.clock.Now()})
	}
}

// open starts the stream of t's log, creating the log first (the stream's
// lock, taken when it opens, keeps a second writer away; for a claimed
// root, the caller's claim, under which prefill already wrote it), then opens the
// log to append to it. Its error is the rest of the refusal's sentence,
// after the session's ID.
func (f *follower) open(t *tracked) error {
	retry := " (tried again on the next change)"
	if t.parent != "" {
		retry = " (tried again when it is named again)"
	}
	repo := f.cfg.Repo
	if err := createLog(repo, t.at); err != nil {
		return fmt.Errorf("%s: %w", retry, err)
	}
	at := t.at
	tr := sessionsource.Transcript{
		SessionID:       t.stream,
		Agent:           AgentName,
		CWD:             repo,
		NewAdapter:      func() sessionsource.Adapter { return newAdapter() },
		Open:            func() (*os.File, error) { return openLogRead(repo, at) },
		Edits:           editNaming(repo, f.s.Dir),
		ParentSessionID: t.parent,
		Subagents:       subagentNaming(f.s.ID),
		FormatTag:       formatSubagents,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		if t.parent != "" { // a retry's wording: see startChild
			return fmt.Errorf("%s: its stream did not start: %w", retry, err)
		}
		return fmt.Errorf(": cannot start its stream%s: %w", retry, err)
	}
	log, err := openLog(repo, t.at)
	if err != nil {
		started.Stop()
		return fmt.Errorf("%s: %w", retry, err)
	}
	t.sess, t.log = started, log
	return nil
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	switch {
	case f.root == nil && f.refused:
		f.cfg.Report("The OpenCode session was refused (see above); nothing was streamed.")
		return
	case f.root == nil && f.s.ID == "":
		f.cfg.Report("No new OpenCode session appeared in " + f.s.Dir + "; nothing was streamed.")
		return
	case f.root == nil:
		f.cfg.Report("OpenCode session " + f.s.ID + " could not be exported (see above); nothing was streamed.")
		return
	}
	name := "OpenCode session " + f.root.id()
	if f.root.failed {
		f.cfg.Report(NotStreaming + " " + f.root.id() + "'s last changes: its last export failed (see above).")
	}
	for _, c := range f.children {
		if c.failed {
			f.cfg.Report(f.refusal(c.id()) + "'s last changes: its last export failed (see above).")
		}
	}
	for _, id := range slices.Sorted(maps.Keys(f.unstarted)) {
		f.cfg.Report(f.refusal(id) + ": " + f.unstarted[id] + " (see above).")
	}
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, name, f.named(name))
	f.cfg.Report(name + " ended")
}

// named is every started session with its name for End's reports: the
// root as name, then its subagents.
func (f *follower) named(name string) []sessionsource.Named {
	out := []sessionsource.Named{{Name: name, Session: f.root.sess}}
	for _, c := range f.children {
		out = append(out, sessionsource.Named{Name: "OpenCode subagent " + c.id(), Session: c.sess})
	}
	return out
}

// stop stops every tracked session's stream if it started (ended or not),
// and closes its log.
func (f *follower) stop() {
	f.each(func(t *tracked) {
		if t.sess != nil {
			t.sess.Stop()
			t.sess = nil
		}
		if t.log != nil {
			t.log.close()
			t.log = nil
		}
	})
}
