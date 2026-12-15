package codex

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

const (
	// formatRollout is the stream format's tag (Transcript.FormatTag) of a
	// session streamed from its rollouts. Streams an earlier build recorded
	// from Codex's app-server, tagged codex-daemon, start again once, and so
	// do those tagged codex-rollout, recorded before file changes were sent
	// as files.edited, and codex-rollout/2, recorded before a session's
	// subagents were sent as subagent.spawned, one per child (their later
	// events would otherwise be renumbered).
	formatRollout = "codex-rollout/3"
	// lookAgainEvery is how often the follower looks whether the day
	// changed (a new day's folder is then watched too), whether the
	// session's files changed size (grown: Windows notifies nothing of what
	// Codex appends to a rollout it keeps open) and, while a file of the
	// session or a new rollout couldn't be read, reads it again (a
	// notification may never come: macOS watches no file it can't open).
	lookAgainEvery = time.Second
	// defaultTurnIdle is Config.TurnIdle's default.
	defaultTurnIdle = 5 * time.Minute
	// drainQuiet is how long the files stay quiet after a turn that ran on
	// once codex exited ended, before the session ends.
	drainQuiet = 750 * time.Millisecond
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second
	// maxDecide bounds the part of the first file read to decide whether it
	// takes the item path.
	maxDecide = 64 << 20
	// maxDays bounds the day folders a new session's rollout is looked for
	// in: the launch day's to today's.
	maxDays = 31
	// maxPendingReads bounds the failed reads of another new rollout of the
	// folder before it is no longer looked at.
	maxPendingReads = 30
	// maxRemembered bounds the files remembered as not the session, the
	// pending ones and the reports made once.
	maxRemembered = 1 << 12
)

var (
	// errTooLargeToDecide: the rollout's first turn passes maxDecide undecided.
	errTooLargeToDecide = errors.New("the session's first turn is too large to decide")
	// errOldFormat: the rollout doesn't take the item path.
	errOldFormat = errors.New("this session's file isn't in a format the stream can follow (a Codex version that doesn't save prompts as items)")
	// errRewritten: a file of the session got shorter than what was
	// streamed of it.
	errRewritten = errors.New("a saved file of the session was rewritten (shorter than what was streamed)")
)

// launchSlack is how much earlier than codex's launch a new session's ID
// (a UUIDv7, its creation time) may be and still be the session codex
// started: clocks are the same machine's, so only rounding matters.
const launchSlack = 5 * time.Second

// Follow streams session s, from Expect or Resume, started on sessions,
// until ctx ends or end is closed (codex exited). For a session from
// Expect it first finds the rollout: the first new first file (not a
// continuation) of the day folders from the launch day's on whose
// session_meta names s.Dir as its cwd and isn't a sub-agent's or headless
// (exec, mcp); until Codex writes it, at the first prompt, it waits,
// reporting so once. Two such files found together are both refused
// (another codex runs in the folder). The session then streams (follow),
// and a later new session of the folder (codex's
// /new, another codex) is reported, not streamed. When end is closed,
// Follow waits until the files settle (trigger's Settle: quiet for 750 ms,
// at most 5 s) and, when a turn still runs then (Codex 0.167 goes on with
// it in the background once its TUI exits), until that turn ends (its
// task_complete or turn_aborted, then 750 ms quiet; Config.Notice says so),
// or stops, leaving the stream open, once the session's files didn't grow
// for Config.TurnIdle. Config.Quit (a Ctrl-C: the user ends the session)
// ends the wait at once, without the rest of a turn still running. It then ends the session, with its subagents, and flushes them within Config.FinalFlush
// (sessionsource.End), stops them and returns nil; a rollout still undecided then takes the old
// response_item path and is refused. When ctx ends first, the stream is
// only stopped: it stays open for a resume.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if err := checkConfig(cfg); err != nil {
		return err
	}
	if s.rollout.Path == "" && s.before == nil {
		return errors.New("codex: Follow needs a session from Expect or Resume")
	}
	return follow(ctx, cfg, s, sessions, end)
}

// follow streams session s's saved rollout (s.rollout, from LocateRollout,
// or the folder's first new one), started on sessions, until ctx ends or,
// after end, the session settles. The stream starts once the
// rollout is known to take the CLI's item path
// (transcript.CodexItemRolloutDecider, fed each new part of the first file
// once): until its first prompt is saved it waits, reporting so once. A
// rollout that can't be read for now (its mode, an I/O error) is reported
// once and read again shortly. The session's files are watched through
// trigger, whose debounced Events call Changed, and their sizes are looked
// at every lookAgainEvery (grown), as Windows notifies nothing of a write
// to a file Codex keeps open. A resumed session's turns,
// which Codex 0.156 saves to a continuation file (rollout-…-<id>_<window>.jsonl), stream after the
// earlier files' lines: a session of one file is read where Codex saves it,
// one with a continuation through a redacted log of its files
// (rollout_chain.go), which the stream switches to, keeping its events,
// when a continuation appears. A rollout removed or renamed
// while followed is reported once and the follow stops (nil). Each step
// shows once Codex saves it, complete. Stopping never ends the session: the
// stream stays open for a resume. Once the session streams, the subagents
// its files spawn (and theirs) stream as its children (subagents.go), from
// their own rollouts, and end with it. follow returns an error when the
// session can't be streamed for good (a rollout that doesn't take the item
// path, one whose first turn passes 64 MiB undecided, a stream that can't
// start) and when the file watch fails.
func follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	if cfg.TurnIdle <= 0 {
		cfg.TurnIdle = defaultTurnIdle
	}
	cfg.limits = cfg.limits.withDefaults()
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("codex: %w", err)
	}
	defer func() { _ = watch.Close() }()
	// The follow's start, or codex's launch when earlier, to the second (a
	// file system may keep times to the second): a subagent's file changed
	// since was written by this run.
	began := time.Now()
	if !s.launched.IsZero() && s.launched.Before(began) {
		began = s.launched
	}
	f := &rolloutFollower{ctx: ctx, cfg: cfg, starter: sessions, s: s, launched: end != nil, began: began.Truncate(time.Second), w: watch,
		folders: map[string]*trigger.Folder{}, decider: transcript.NewCodexItemRolloutDecider(),
		ignored: map[string]bool{}, pending: map[string]int{}, judged: map[string]bool{}, reported: map[string]bool{}, threads: &childThreads{},
		rootDirty: true}
	defer f.stopAll()
	defer f.closeChain()
	if s.rollout.Path != "" {
		if err := f.take(s.rollout); err != nil {
			return err
		}
		// Decide at once on what is saved already; later writes come as
		// Events.
		if started, done := f.start(); done {
			return f.err
		} else if started {
			f.sess.Changed()
		}
	} else {
		if err := f.watchDays(); err != nil {
			return err
		}
		f.cfg.report("Waiting for the new Codex session's file in " + printable(filepath.Join(cfg.CodexHome, rolloutsFolder)) + " (Codex saves a session at its first prompt)")
		if f.discover() {
			return f.err
		}
	}
	return f.loop(end)
}

// rolloutFollower is Follow's state, owned by its loop.
type rolloutFollower struct {
	ctx      context.Context
	cfg      Config
	starter  Starter
	s        Session
	launched bool      // codex runs: end closes, and other new sessions of the folder are reported
	began    time.Time // when the follow (or codex) started, to the second: subagent.live
	w        *trigger.FileWatch
	folders  map[string]*trigger.Folder // the day folders watched, by y/m/d
	today    string                     // the day folder when last looked

	// Finding a new session's rollout (chain nil until found).
	ignored   map[string]bool // "y/m/d/name": new files that aren't the session
	ambiguous bool            // two new rollouts were the session's: none is streamed
	unjudged  bool            // a new file's session_meta couldn't be read yet: look again

	// The session's rollout, once known.
	r              Rollout
	dir, day, name string // the first file's folder, day folder (y/m/d) and name
	chain          *rolloutChain
	decider        *transcript.CodexItemRolloutDecider
	fed            int64           // bytes of the first file fed to decider
	item           bool            // decided to take the item path: never decided again
	reads          int             // times the first file was read to decide (tests)
	rescan         bool            // a continuation or a folder changed: look for continuations
	pending        map[string]int  // new rollouts to judge, with the reads that failed
	judged         map[string]bool // new rollouts judged: never read again
	others         []string        // other new sessions of the folder, reported

	waiting  bool            // "waiting for the first prompt" was reported
	unread   bool            // "can't read it for now" was reported
	reported map[string]bool // messages reported once
	err      error           // why it can't be streamed for good, once done

	sess     sessionsource.Session // nil until started
	streamed bool                  // a stream of the session started (it may have stopped since: combine)

	// The session's subagents (subagents.go), once it streams: found from
	// the spawn records of its files (rootScans, read again once rootDirty)
	// and of theirs, by thread, in the order found; threads is the set the
	// watch's matchers read.
	children     map[string]*child
	childOrder   []*child
	childMoves   int  // subagents tracked, located, started or dropped: followChildren tells a change
	childrenSaid bool // their end was said (endChildren, leaveChildren): never again
	childFolders int  // day folders watched for subagents (watchForChild), at most foldersPer times the limit
	rootScans    fileScans
	rootDirty    bool // a file of the session's may have changed since its last read for spawns
	threads      *childThreads
	listings     map[string][]fs.DirEntry // day folders listed in this look at the subagents (followChildren); nil between looks

	sized int64 // the session's files' total size at the last tick (grown)

	// Once codex exited while a turn ran (Codex 0.167 keeps running it in
	// the background), the follow drains: it goes on until the turn ends
	// (rootScans' turn marks, and its subagents').
	draining  bool
	read      int64        // the session's bytes turns read
	lastWrite time.Time    // when turns last found them grown, while draining
	running   turnsRunning // whose turns ran at turnRunning's last look
	saidKids  []string     // the subagents a Ctrl-C's or a drain's line named, left open: not said again
}

// loop reacts to the watch's Events (trigger debounces them) until ctx
// ends, the follow is over, or, once end is closed, the files settled and
// no turn runs: one still running then (Codex finishes it in the
// background after its TUI exits) is drained first (drainTick), unless
// cfg.Quit closes (the user ends the session), which ends it at once.
func (f *rolloutFollower) loop(end <-chan struct{}) error {
	tick := time.NewTicker(lookAgainEvery)
	defer tick.Stop()
	f.today = dayFolder(time.Now())
	settled := f.w.Settled()
	quit := f.cfg.Quit
	for {
		select {
		case <-f.ctx.Done():
			return nil
		case <-quit:
			// Closing now: what is saved already is read first, a turn
			// still running is not waited for.
			if f.fire() {
				return f.err
			}
			if f.turnRunning() {
				// The user ends the session: the rest of the turns Codex runs
				// on isn't streamed (a resume of the session streams it).
				what, plural := f.running.what("the turn")
				it := "it"
				if plural {
					it = "them"
				}
				msg := fmt.Sprintf("Codex session %s: closing the session without the rest of %s, which Codex still runs ('entire stream codex -- resume %s' streams the session again, with %s)", f.r.ID, what, f.r.ID, it)
				if kids := f.running.kidsStopped(); kids != "" {
					msg += "; " + kids
				}
				f.saidKids = f.running.kids
				f.cfg.report(msg)
				f.cfg.notice(msg)
			}
			f.finish()
			return f.err
		case <-end:
			end = nil
			f.w.Settle()
			if f.fire() { // a file written at the last moment is read now
				return f.err
			}
		case ev := <-f.w.Events():
			f.note(ev)
			// Events already due are one reaction with this one.
			for more := true; more; {
				select {
				case ev := <-f.w.Events():
					f.note(ev)
				default:
					more = false
				}
			}
			if f.fire() {
				return f.err
			}
		case <-settled:
			if f.fire() {
				return f.err
			}
			if f.turnRunning() {
				settled = nil
				f.draining, f.lastWrite = true, time.Now() // read was set by turnRunning
				what, plural := f.running.what("a turn")
				was, it, ends := "was", "it", "it ends"
				if plural {
					was, it, ends = "were", "them", "they end"
				}
				msg := fmt.Sprintf("Codex session %s: codex exited while %s %s still running, and Codex goes on with %s in the background; streaming until %s (Ctrl-C ends the session now, without the rest of %s)", f.r.ID, what, was, it, ends, it)
				f.cfg.report(msg)
				f.cfg.notice(msg)
				continue
			}
			f.finish()
			return f.err
		case err := <-f.w.Errors():
			return fmt.Errorf("codex: %w", err)
		case now := <-tick.C:
			if dayFolder(now) != f.today || f.unreadable() {
				// A new day's folder is watched too, for a new session's
				// rollout or a continuation; a file that couldn't be read
				// is read again.
				f.today, f.rescan, f.rootDirty = dayFolder(now), true, true
				if f.fire() {
					return f.err
				}
			} else if f.childrenDue(now) {
				// A subagent's rollout not found yet is looked for again,
				// a stream that couldn't start started again, a file not
				// watched read again.
				if f.fire() {
					return f.err
				}
			}
			if f.draining {
				if f.drainTick(now) {
					return f.err
				}
			} else if f.grown() && f.fire() {
				return f.err
			}
		}
	}
}

// turnRunning reports whether a turn of the session or of one of its
// subagents is still running (turns), and notes when their files last
// grew. A session not
// streaming has none. A file that can't be read is reported once: at the
// end's settle the session then has none (the follow ends as before),
// while draining the turn runs on (TurnIdle bounds it).
func (f *rolloutFollower) turnRunning() bool {
	var running bool
	var read int64
	var err error
	if f.chain != nil && f.sess != nil && len(f.chain.files) > 0 {
		running, read, err = f.rootScans.update(f.chain.files, f.chain.open)
	}
	// Its subagents' turns and writes count too: the root may wait on one.
	kids, childRead := f.childTurns()
	f.running = turnsRunning{root: running || err != nil && f.draining, kids: kids}
	childRunning := len(kids) > 0
	running = running || childRunning
	read += childRead
	if read != f.read {
		f.read, f.lastWrite = read, time.Now()
	}
	switch {
	case err != nil && f.draining:
		f.reportOnce(fmt.Sprintf("Codex session %s: can't read its file for now (%v); reading it again shortly", f.r.ID, err))
		return true
	case err != nil:
		f.reportOnce(fmt.Sprintf("Codex session %s: can't tell whether a turn still runs (%v); ending the session", f.r.ID, err))
		return childRunning
	}
	return running
}

// drainTick is the drain's look at each tick: it streams what was written,
// then ends the session once no turn runs and the session's files haven't
// grown for drainQuiet, or stops (leaving the stream open, for a resume to
// go on) once they haven't grown for cfg.TurnIdle while a turn runs. Only the
// session's own files count: other sessions' writes keep nothing alive. It
// reports whether the follow is over.
func (f *rolloutFollower) drainTick(now time.Time) (done bool) {
	if f.fire() {
		return true
	}
	running := f.turnRunning()
	quiet := now.Sub(f.lastWrite)
	switch {
	case !running && quiet >= drainQuiet:
		f.finish()
		return true
	case running && quiet >= f.cfg.TurnIdle:
		// A quiet turn may be a long command, not a dead one: the stream
		// stops, open, never closed mid-turn.
		what, _ := f.running.what("its turn")
		streams := "the stream"
		if len(f.running.kids) > 0 {
			streams = "the streams"
		}
		msg := fmt.Sprintf("Codex session %s: %s wrote nothing for %s after codex exited; stopped streaming and left %s open ('entire stream codex -- resume %s' resumes it)", f.r.ID, what, f.cfg.TurnIdle, streams, f.r.ID)
		f.saidKids = f.running.kids
		f.cfg.report(msg)
		f.cfg.notice(msg)
		return true
	}
	return false
}

// grown reports whether the session's files changed size since the last
// tick. Codex keeps its rollout open while it runs, and on Windows a write
// through a handle kept open notifies nothing until it is closed (the
// folder's entry isn't updated): the session's first prompt and every later
// step would only be read once codex exits. A file's own size is current,
// so each tick looks at it. A file that can't be opened counts as empty:
// it is read again at its next change, or, unreadable, at each tick.
func (f *rolloutFollower) grown() bool {
	if f.chain == nil {
		return false
	}
	var total int64
	for _, cf := range f.chain.files {
		file, err := f.chain.open(cf)
		if err != nil {
			continue
		}
		if info, err := file.Stat(); err == nil {
			total += info.Size()
		}
		_ = file.Close()
	}
	changed := total != f.sized
	f.sized = total
	return changed
}

// unreadable reports whether a file the follow waits for couldn't be read
// for now: the session's, a continuation or another new rollout. (A
// subagent not located or started yet is looked at again too: childrenDue.)
func (f *rolloutFollower) unreadable() bool {
	if f.chain == nil {
		return f.unjudged
	}
	return f.unread || len(f.pending) > 0 || len(f.chain.unread) > 0
}

// note records what an Event says changed; fire reacts. While a new
// session's rollout is looked for, fire looks at every day folder. Once
// it is known, a continuation's change makes the chain be looked at again,
// as does a folder's (it may have gone, or hold a new file), and a new
// rollout while codex runs is judged once (another session of the folder,
// reported). A followed subagent's file is its subagent's change only,
// never judged as another session (a dropped one's is judged as any new
// rollout: a subagent's is never taken for another session). The chain's own files are read at every reaction.
func (f *rolloutFollower) note(ev trigger.Event) {
	if f.chain == nil {
		return
	}
	if ev.Folder != nil && ev.Name != "" {
		if c := f.children[firstFileID(ev.Name)]; c != nil && !c.dropped {
			if c.r.Path == "" || filepath.Join(ev.Folder.Dir(), ev.Name) == c.r.Path {
				c.dirty = true
			}
			return
		}
	}
	f.rootDirty = true // a subagent's change alone doesn't read the session's files for spawns
	switch {
	case ev.Folder == nil || ev.Name == "":
		f.rescan = true
		for _, c := range f.childOrder {
			c.dirty = true
		}
	case continuation(ev.Name, f.r.ID) != "":
		f.rescan = true
	case f.launched && ev.Name != f.name && firstFileID(ev.Name) != "":
		path := filepath.Join(ev.Folder.Dir(), ev.Name)
		if !f.judged[path] && len(f.pending) < maxRemembered {
			if _, ok := f.pending[path]; !ok {
				f.pending[path] = 0
			}
		}
	}
}

// fire is the reaction to Events: looking for a new session's rollout,
// then Changed once the stream started, else deciding again whether it can
// (done when it never will). A stream that starts here reads the files
// from their start.
func (f *rolloutFollower) fire() (done bool) {
	if f.chain == nil {
		return f.discover()
	}
	f.checkPending()
	if f.rescan {
		f.rescan = false
		if err := f.watchChain(); err != nil {
			f.err = err
			return true
		}
		if added, err := f.chain.scan(scanFrom(f.chain.last().day, time.Now())); err != nil {
			f.readError(err)
		} else if added > 0 {
			f.cfg.report(fmt.Sprintf("Codex session %s: following its continuation %s (Codex saves a resumed session's turns to a new file)", f.r.ID, printable(f.chain.last().name)))
		}
		if err := f.watchChain(); err != nil { // the folders of the files found
			f.err = err
			return true
		}
		if len(f.chain.files) > 1 && !f.chain.combined() && f.combine() {
			return true
		}
	}
	if f.sess != nil {
		if f.copyChain() {
			return true
		}
		f.followChildren(false)
		return false
	}
	started, done := f.start()
	if started {
		f.sess.Changed()
	} else if !done {
		f.followChildren(false) // once it streamed, its subagents stream on while it can't
	}
	return done
}

// scanFrom is the first day folder a rescan for continuations looks in:
// the last file's, or yesterday's when that is later, since a new
// continuation is saved when the session is resumed, now (around midnight,
// yesterday's folder). An old session's folders since aren't walked at
// every change; the scan when the follow starts finds every continuation.
func scanFrom(lastDay string, now time.Time) string {
	if y := dayFolder(now.AddDate(0, 0, -1)); y > lastDay {
		return y
	}
	return lastDay
}

// take makes r the followed session's first file: its folder watched
// before anything is read, the session's stream state lock claimed
// (Config.Claim) before its logs are touched, its chain (continuations,
// and a log when there are any) opened. A session another run streams is
// refused, its logs left as they are.
func (f *rolloutFollower) take(r Rollout) error {
	day, err := rolloutDay(f.cfg.CodexHome, r.Path)
	if err != nil {
		return err
	}
	f.r, f.dir, f.day, f.name = r, filepath.Dir(r.Path), day, filepath.Base(r.Path)
	// The folders watched to find it now watch for the session's files.
	for d := range f.folders {
		if err := f.watch(d); err != nil {
			return err
		}
	}
	if err := f.watch(f.day); err != nil {
		return err
	}
	if f.cfg.Claim != nil {
		if err := f.cfg.Claim(r.ID); err != nil {
			return fmt.Errorf("cannot start its stream: %w", err)
		}
	}
	chain, err := openChain(f.cfg, r)
	if err != nil {
		return err
	}
	f.chain = chain
	return f.watchChain()
}

func (f *rolloutFollower) closeChain() {
	if f.chain != nil {
		f.chain.close()
	}
}

// watch watches day folder day (y/m/d) of the sessions folder, or, until
// Codex creates it, its nearest existing ancestor (trigger), for the files
// that matter now (match).
func (f *rolloutFollower) watch(day string) error {
	if f.cfg.limits.failWatch != nil {
		if err := f.cfg.limits.failWatch(day); err != nil {
			return fmt.Errorf("codex: watch Codex's sessions folder %s: %w", day, err)
		}
	}
	folder := f.folders[day]
	if folder == nil {
		folder = &trigger.Folder{Home: f.cfg.CodexHome, Path: append([]string{rolloutsFolder}, strings.Split(day, "/")...)}
	}
	if err := f.w.Watch(folder, f.match(day)); err != nil {
		return fmt.Errorf("codex: watch Codex's sessions folder %s: %w", day, err)
	}
	f.folders[day] = folder // only once watched: one that failed is watched again when asked
	return nil
}

// match is which files of day folder day make Events: before the session's
// rollout is known, a new first file; then the session's files, its
// continuations, its subagents' first files (threads, read under its
// lock), and, while codex runs, another new first file. Otherwise it reads
// only what doesn't change once taken (the watch calls it from its own
// goroutine).
func (f *rolloutFollower) match(day string) func(string) bool {
	id, first, launched, before, threads := f.r.ID, f.name, f.launched, f.s.before, f.threads
	return func(name string) bool {
		if id != "" && (name == first || continuation(name, id) != "" || threads.has(name)) {
			return true
		}
		return (id == "" || launched) && firstFileID(name) != "" && !before[day+"/"+name]
	}
}

// watchChain watches the folders of the chain's files, of a continuation
// waiting to be judged, and yesterday's and today's, where a resumed
// session's next continuation is saved.
func (f *rolloutFollower) watchChain() error {
	now := time.Now()
	days := []string{dayFolder(now.AddDate(0, 0, -1)), dayFolder(now)}
	if f.chain.waiting != "" {
		days = append(days, f.chain.waiting)
	}
	for _, cf := range f.chain.files {
		days = append(days, cf.day)
	}
	for _, day := range days {
		if f.folders[day] != nil {
			continue
		}
		if err := f.watch(day); err != nil {
			return err
		}
	}
	return nil
}

// days are the day folders a new session's rollout is looked for in: the
// launch day's to today's (local time), the newest maxDays.
func (f *rolloutFollower) days() []string {
	y, m, d := f.s.launched.Date()
	first := time.Date(y, m, d, 12, 0, 0, 0, time.Local)
	if today := time.Now(); today.Sub(first) > maxDays*24*time.Hour {
		y, m, d = today.AddDate(0, 0, 1-maxDays).Date()
		first = time.Date(y, m, d, 12, 0, 0, 0, time.Local)
	}
	var days []string
	for day := first; dayFolder(day) <= dayFolder(time.Now()) && len(days) < maxDays; day = day.AddDate(0, 0, 1) {
		days = append(days, dayFolder(day))
	}
	return days
}

// watchDays watches each day folder of days not watched yet.
func (f *rolloutFollower) watchDays() error {
	for _, day := range f.days() {
		if f.folders[day] != nil {
			continue
		}
		if err := f.watch(day); err != nil {
			return err
		}
	}
	return nil
}

// ours reports whether a new rollout's session_meta is one a terminal
// codex started here: its ID the file's, a terminal TUI's session (see
// rolloutMeta.terminal), run in s.Dir.
func (f *rolloutFollower) ours(meta rolloutMeta, id string) bool {
	return meta.ID == id && meta.terminal() && inCheckout(f.cfg.Repo, meta.CWD) && sameDir(meta.CWD, f.s.Dir)
}

// begunBefore reports whether session id, by its ID (a UUIDv7 holds its
// creation time), began before codex was launched: another codex's.
func (f *rolloutFollower) begunBefore(id string) bool {
	t, ok := idTime(id)
	return ok && !f.s.launched.IsZero() && t.Before(f.s.launched.Add(-launchSlack))
}

// idTime is the creation time a UUIDv7 session ID holds (its first 48 bits,
// Unix milliseconds); ok is false for another kind of ID.
func idTime(id string) (time.Time, bool) {
	if !ValidID(id) || id[14] != '7' {
		return time.Time{}, false
	}
	ms, err := strconv.ParseUint(id[0:8]+id[9:13], 16, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(int64(ms)), true //nolint:gosec // 48 bits
}

// discover looks for a new session's rollout in the day folders (see
// Follow); done is true when the follow is over. Files whose session_meta
// isn't written yet, or can't be read for now, are looked at again later;
// other files are set aside, never read again.
func (f *rolloutFollower) discover() (done bool) {
	if f.ambiguous {
		return false
	}
	if err := f.watchDays(); err != nil {
		f.err = err
		return true
	}
	var found []Rollout
	f.unjudged = false
	for _, day := range f.days() {
		entries, err := readDayFolder(f.cfg.CodexHome, day)
		if errors.Is(err, errTooManyEntries) {
			// The listing is cut: the new session's file may not be in it.
			f.ambiguous = true
			f.reportOnce(fmt.Sprintf("%s: Codex's sessions folder %s has more than %d entries, so the new session's file can't be found in it; nothing is streamed.", NotStreaming, day, maxRolloutEntries))
			return false
		}
		if err != nil {
			f.unjudged = true
			f.reportOnce(fmt.Sprintf("Cannot list Codex's sessions folder %s (listed again shortly): %v", day, err))
			continue
		}
		for _, e := range entries {
			key := day + "/" + e.Name()
			id := firstFileID(e.Name())
			if id == "" || f.s.before[key] || f.ignored[key] || !e.Type().IsRegular() {
				continue
			}
			meta, err := readRolloutMeta(f.cfg.CodexHome, day, e.Name())
			switch {
			case errors.Is(err, ErrUnknownSession): // session_meta not written yet
				f.unjudged = true
				continue
			case err != nil:
				f.unjudged = true
				f.reportOnce(fmt.Sprintf("Cannot read new Codex session file %s (read again shortly): %v", printable(e.Name()), err))
				continue
			case !f.ours(meta, id):
				f.ignore(key)
				continue
			case f.begunBefore(id):
				f.ignore(key)
				f.reportOnce(fmt.Sprintf("Skipping new Codex session file %s: its session began before this codex started (another codex in %s).", printable(e.Name()), printable(f.s.Dir)))
				continue
			}
			found = append(found, Rollout{ID: id, Path: filepath.Join(f.cfg.CodexHome, rolloutsFolder, filepath.FromSlash(day), e.Name()), CWD: meta.CWD})
		}
	}
	if len(found) > 0 && f.otherCodex(found) {
		return false
	}
	switch len(found) {
	case 0:
		return false
	case 1:
		if err := f.take(found[0]); err != nil {
			f.err = err
			return true
		}
		f.s.ID = found[0].ID
		f.cfg.report("Found the new Codex session " + found[0].ID + " (" + printable(found[0].Path) + ")")
		started, done := f.start()
		if started {
			f.sess.Changed()
		}
		return done
	}
	f.ambiguous = true
	var ids []string
	for _, r := range found {
		ids = append(ids, r.ID)
	}
	slices.Sort(ids)
	f.reportOnce(NotStreaming + ": " + strings.Join(ids, " and ") + " started together in " + printable(f.s.Dir) +
		"; another codex runs in this folder, so neither is streamed. To stream one, quit it and run 'entire stream codex -- resume <id>'.")
	return false
}

// ignore sets new file key aside: it is never read again.
func (f *rolloutFollower) ignore(key string) {
	if len(f.ignored) < maxRemembered {
		f.ignored[key] = true
	}
}

// otherCodex reports whether another codex runs in the launch folder
// (Config.OtherCodex), and if so refuses the new rollouts found, for good:
// its sessions there can't be told from ours. When the check can't run,
// that is reported once and the new session is told apart by its start
// time only.
func (f *rolloutFollower) otherCodex(found []Rollout) bool {
	if f.cfg.OtherCodex == nil {
		return false
	}
	pids, err := f.cfg.OtherCodex(f.s.Dir)
	if err != nil {
		f.reportOnce(fmt.Sprintf("Can't check for another codex in %s (%v); telling the new session apart by its start time only.", printable(f.s.Dir), err))
		return false
	}
	if len(pids) == 0 {
		return false
	}
	f.ambiguous = true
	var ids, ps []string
	for _, r := range found {
		ids = append(ids, r.ID)
	}
	for _, p := range pids {
		ps = append(ps, strconv.Itoa(p))
	}
	f.reportOnce(fmt.Sprintf("%s: %s appeared in %s while another codex runs there (process %s), so it can't be told from that codex's sessions; nothing is streamed. To stream it, quit it and run 'entire stream codex -- resume <id>'.",
		NotStreaming, strings.Join(ids, " and "), printable(f.s.Dir), strings.Join(ps, ", ")))
	return true
}

// checkPending judges the new rollouts that appeared while the session
// streams: another session codex (its /new) or another codex started in
// the folder is reported once, not streamed. One whose session_meta isn't
// written yet stays pending.
func (f *rolloutFollower) checkPending() {
	for path := range f.pending {
		rel, err := filepath.Rel(filepath.Join(f.cfg.CodexHome, rolloutsFolder), filepath.Dir(path))
		name := filepath.Base(path)
		id := firstFileID(name)
		if err != nil || !filepath.IsLocal(rel) || id == "" || id == f.r.ID {
			delete(f.pending, path)
			continue
		}
		meta, err := readRolloutMeta(f.cfg.CodexHome, filepath.ToSlash(rel), name)
		switch {
		case errors.Is(err, ErrUnknownSession): // session_meta not written yet
			continue
		case err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errNotRollout) && f.pending[path] < maxPendingReads:
			f.pending[path]++ // can't be read for now: again at the next look
			continue
		}
		delete(f.pending, path)
		if len(f.judged) < maxRemembered {
			f.judged[path] = true
		}
		if err != nil || !f.ours(meta, id) || slices.Contains(f.others, id) {
			continue
		}
		f.others = append(f.others, id)
		f.cfg.report(fmt.Sprintf("%s %s: another Codex session started in %s (codex's /new, or another codex); this run streams %s. To stream it, quit it and run 'entire stream codex -- resume %s'.", NotStreaming, id, printable(f.s.Dir), f.r.ID, id))
	}
}

// gone reports that the session's (last) file was removed or renamed; the
// follow stops.
func (f *rolloutFollower) gone(path string) bool {
	what := "stopped streaming, the stream stays open"
	if f.sess == nil {
		what = "nothing was streamed"
	}
	f.cfg.report(fmt.Sprintf("Codex session %s: its saved file %s was removed or renamed (Codex compresses inactive sessions); %s.", f.r.ID, printable(path), what))
	f.err = fmt.Errorf("%w: session %s: %s", sessionsource.ErrTranscriptGone, f.r.ID, printable(path))
	return true
}

// combine switches the session to reading through its log once a
// continuation appeared: a stream reading the first file itself is
// stopped (it stays open), the log written from the files, and the stream
// started again on it. The client then resumes it after its last ack
// (livestream's resume, as a rerun does): the log's lines are the first
// file's, redacted as the stream redacts them, then the continuation's, so
// its events up to there are the same and nothing is lost or sent twice.
// Were they different, the client would start a new stream from seq 1.
func (f *rolloutFollower) combine() (done bool) {
	streaming := f.sess != nil
	f.stopRoot() // its subagents stream on
	if err := f.chain.combine(); err != nil {
		f.err = err
		return true
	}
	if !streaming {
		return false // the stream starts on the log once decided (fire)
	}
	started, done := f.startStream()
	if started {
		f.sess.Changed()
	}
	return done
}

// copyChain notes the chain's new lines, copying them to its log when
// there is one, and tells the stream.
func (f *rolloutFollower) copyChain() (done bool) {
	grew, err := f.chain.sync()
	switch {
	case f.chain.err != nil: // the log is torn: following on would stream it wrong
		f.err = f.chain.err
		return true
	case errors.Is(err, fs.ErrNotExist):
		last := f.chain.last()
		return f.gone(filepath.Join(f.cfg.CodexHome, rolloutsFolder, last.day, last.name))
	case err != nil:
		f.readError(err)
	case f.unread:
		f.unread = false
		f.cfg.report(fmt.Sprintf("Codex session %s: its saved files can be read again", f.r.ID))
	}
	if grew {
		f.sess.Changed()
	}
	return false
}

// readError reports, once until reading works again, that a file can't be
// read for now: it is read again at its next change.
func (f *rolloutFollower) readError(err error) {
	if !f.unread {
		f.unread = true
		f.cfg.report(fmt.Sprintf("Codex session %s: can't read its saved file for now (%v); reading it again shortly", f.r.ID, err))
	}
}

// reportOnce reports msg the first time it is seen.
func (f *rolloutFollower) reportOnce(msg string) {
	if f.reported[msg] {
		return
	}
	if len(f.reported) >= maxRemembered {
		clear(f.reported)
	}
	f.reported[msg] = true
	f.cfg.report(msg)
}

// start starts the stream once the rollout is decided to take the item
// path. done is true when it never will (f.err says why) or the file is
// gone; a file that can't be read for now is read again at its next change.
func (f *rolloutFollower) start() (started, done bool) {
	if f.item { // a stream stopped to switch to the log, not started again yet
		return f.startStream()
	}
	item, decided, err := f.decide()
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, f.gone(f.r.Path)
	case errors.Is(err, errTooLargeToDecide):
		f.err = err
		return false, true
	case err != nil:
		f.readError(err)
		return false, false
	case !decided:
		if !f.waiting {
			f.waiting = true
			f.cfg.report(fmt.Sprintf("Codex session %s: waiting for the session's first prompt to be saved", f.r.ID))
		}
		return false, false
	case !item:
		f.err = errOldFormat
		return false, true
	}
	f.item = true
	return f.startStream()
}

// startStream starts the stream of a rollout decided to take the item
// path, its files' complete lines copied to its log first.
func (f *rolloutFollower) startStream() (started, done bool) {
	if f.unread {
		f.unread = false
		f.cfg.report(fmt.Sprintf("Codex session %s: its saved file can be read again", f.r.ID))
	}
	if _, err := f.chain.sync(); err != nil {
		if f.chain.err != nil {
			f.err = f.chain.err
			return false, true
		}
		f.readError(err)
		return false, false
	}
	// The stream reads what the chain reads now; combine starts another
	// when that changes.
	var open func() (*os.File, error)
	if f.chain.combined() {
		repo, id := f.cfg.Repo, f.r.ID
		open = func() (*os.File, error) { return openRolloutLog(repo, id) }
	} else {
		home, day, name := f.cfg.CodexHome, f.day, f.name
		open = func() (*os.File, error) { return openRollout(home, day, name) }
	}
	tr := sessionsource.Transcript{
		SessionID:  f.r.ID,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: sessionAdapter,
		// The first file itself, or the session's files in order (its
		// redacted log) once Codex saved a resumed turn to another.
		Open:      open,
		FormatTag: formatRollout,
		Edits:     editNaming(f.cfg.Repo, f.r.CWD),
		Subagents: subagentNaming(f.r.ID),
	}
	sess, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.err = fmt.Errorf("cannot start its stream: %w", err)
		return false, true
	}
	f.sess, f.streamed = sess, true
	f.cfg.report("Streaming Codex session " + f.r.ID)
	f.followChildren(false) // the subagents its files spawned already
	return true, false
}

// decide feeds the decider the first file's bytes it hasn't read yet, up to
// maxDecide in all, and returns its decision.
func (f *rolloutFollower) decide() (item, decided bool, err error) {
	f.reads++
	file, err := openRollout(f.cfg.CodexHome, f.day, f.name)
	if err != nil {
		if _, statErr := os.Lstat(f.r.Path); errors.Is(statErr, fs.ErrNotExist) {
			return false, false, fs.ErrNotExist
		}
		return false, false, err
	}
	defer file.Close()
	item, decided, err = feedDecider(f.decider, file, &f.fed)
	switch {
	case errors.Is(err, errTooLargeToDecide):
		return false, false, fmt.Errorf("%w (over %d MiB)", err, maxDecide>>20)
	case err != nil:
		return false, false, fmt.Errorf("read %s: %w", f.r.Path, err)
	}
	return item, decided, nil
}

// feedDecider feeds d file's bytes from *fed on, counting them in *fed,
// until it decides whether the rollout takes the item path or the file's
// end; past maxDecide in all, undecided, it returns errTooLargeToDecide.
func feedDecider(d *transcript.CodexItemRolloutDecider, file *os.File, fed *int64) (item, decided bool, err error) {
	if st, err := file.Stat(); err == nil && st.Size() <= *fed {
		return false, false, nil // nothing new
	}
	buf := make([]byte, 256<<10)
	for {
		n, rerr := file.ReadAt(buf, *fed)
		if n > 0 {
			*fed += int64(n)
			if item, decided = d.Feed(buf[:n]); decided {
				return item, true, nil
			}
		}
		if *fed > maxDecide {
			return false, false, errTooLargeToDecide
		}
		if errors.Is(rerr, io.EOF) {
			return false, false, nil
		}
		if rerr != nil {
			return false, false, rerr //nolint:wrapcheck // the callers say what was read
		}
	}
}

// finish ends the session once the end settled (or says why there is
// none), then flushes its last events and session.close within
// cfg.FinalFlush (sessionsource.End; stop, deferred, stops it). The rollout is final now: one
// still undecided takes the old response_item path, and is refused.
func (f *rolloutFollower) finish() {
	switch {
	case f.chain == nil && f.ambiguous:
		f.cfg.report("The new Codex session couldn't be told apart (see above); nothing was streamed.")
		return
	case f.chain == nil:
		f.cfg.report("Codex saved no new session in " + printable(f.s.Dir) + " (it saves one at the first prompt); nothing was streamed.")
		return
	case f.sess == nil && f.unread:
		what := "nothing was streamed"
		if f.streamed {
			what = "its stream stopped and stays open"
		}
		f.cfg.report(fmt.Sprintf("Codex session %s: its saved file couldn't be read; %s.", f.r.ID, what))
		f.leaveChildren()
		return
	case f.sess == nil:
		if item, decided := f.decider.Flush(); !f.item && (!decided || !item) {
			f.err = errOldFormat
			f.leaveChildren()
			return
		}
		if _, done := f.startStream(); done || f.sess == nil {
			f.leaveChildren()
			return
		}
	}
	what := "Codex session " + f.r.ID
	named := append([]sessionsource.Named{{Name: what, Session: f.sess}}, f.endChildren()...)
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.report, what, named)
	f.cfg.report(what + " ended")
}

// stopRoot stops the session's own stream if it started, leaving it open;
// its subagents' stream on.
func (f *rolloutFollower) stopRoot() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}

// stopAll stops the session's stream and its subagents', leaving them open.
// A follow over before its end (its file gone, its log torn, the watch
// failed, a drain given up) says so of each subagent (leaveChildren); a
// cancelled one (the command interrupted) says nothing.
func (f *rolloutFollower) stopAll() {
	if f.ctx.Err() == nil {
		f.leaveChildren()
	}
	f.stopRoot()
	f.stopChildren()
}
