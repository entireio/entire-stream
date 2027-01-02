package devin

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
	// minGap is the least time between two reads of the database: a change
	// sooner waits for it.
	minGap = time.Second
	// poll is how often the database's files are compared with how they were
	// at the last read (a stat), should a change not be notified.
	poll = 2 * time.Second
	// maxReported bounds the status lines remembered as said.
	maxReported = 256
)

// NotStreaming starts every Report line that means the session, or its last
// changes, are not streamed; the command keeps those lines for its summary.
const NotStreaming = "Not streaming Devin session"

// Follow streams session s (for a new one of Expect, once Devin created it:
// the one session new in its folder; two are refused for good), from its
// Launched on (belonging), until ctx ends (the stream is stopped and stays
// open) or end is closed (once the database settled, the session is read a
// last time, ended and flushed within Config.FinalFlush). A nil end never
// closes.
//
// Each change of Devin's database (a notification, debounced, or a change of
// its files' sizes or times seen every 2 s) reads the session's conversation,
// at most once a second, and appends to the session's log the messages that
// changed, redacted, and a drop line for those that left the conversation. A
// read that fails is reported and tried again on the next change. It returns
// an error only when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if err := checkConfig(cfg); err != nil {
		return err
	}
	if !ValidID(s.ID) && (s.ID != "" || s.known == nil) {
		return fmt.Errorf("devin: %.40q is not a Devin session ID", s.ID)
	}
	if s.Launched.IsZero() {
		return errors.New("devin: a session is followed only from the launch of its devin")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	// The database and its write-ahead log. The shared-memory index (-shm)
	// changes on reads too.
	names := []string{filepath.Base(cfg.Database), filepath.Base(cfg.Database) + "-wal"}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("devin: %w", err)
	}
	defer watch.Close()
	if err := watch.Watch(&trigger.Folder{Home: filepath.Dir(cfg.Database)}, func(n string) bool { return slices.Contains(names, n) }); err != nil {
		return fmt.Errorf("devin: watch Devin's database: %w", err)
	}
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s, files: names, known: maps.Clone(s.known), reported: map[string]bool{}}
	defer f.stop()
	f.look(true)
	ticks := time.NewTicker(poll)
	defer ticks.Stop()
	var due <-chan time.Time
	arm := func() {
		if due == nil {
			due = time.After(max(0, time.Until(f.last.Add(minGap))))
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end = nil
			f.exited = time.Now()
			watch.Settle()
		case <-watch.Events():
			arm()
		case <-ticks.C:
			arm()
		case <-due:
			due = nil
			f.look(false)
			if !f.twice && !f.refused {
				arm()
			}
		case <-watch.Settled():
			f.look(true)
			f.finish()
			return nil
		case err := <-watch.Errors():
			return fmt.Errorf("devin: %w", err)
		}
	}
}

// done, as a session's last activity, says not to look at it again.
const done = -1

// subagentTool is the tool Devin starts a subagent with.
const subagentTool = "run_subagent"

type follower struct {
	ctx      context.Context
	cfg      Config
	starter  Starter
	s        Session
	files    []string         // the database files whose changes count
	known    map[string]int64 // Session.known, and done with those reported
	reported map[string]bool

	lastRead string    // the files as they were before the last read that worked
	twice    bool      // the read before that one started from the same files
	last     time.Time // when the last read ended

	seen   seenRows
	sess   sessionsource.Session // nil until the stream started
	log    *sessionLog
	failed bool // the last read failed
	// refused: the new session can't be told or used, or the session went on
	// in another folder. Nothing more is read.
	refused bool
	exited  time.Time // when devin exited, zero while it runs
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

// fingerprint is the database files' sizes and times (a stat each).
func (f *follower) fingerprint() string {
	var b strings.Builder
	for _, name := range f.files {
		if info, err := os.Lstat(filepath.Join(filepath.Dir(f.cfg.Database), name)); err == nil {
			fmt.Fprintf(&b, "%d@%d", info.Size(), info.ModTime().UnixNano())
		}
		b.WriteByte(';')
	}
	return b.String()
}

// look reads the session when the database changed since the last read
// (force: always), starting its stream first. Each state of the files is read
// twice, a gap apart: SQLite writes a commit to the write-ahead log before
// readers can see it, so a read in between finds the old messages in files
// that no longer change.
func (f *follower) look(force bool) {
	now := f.fingerprint() // before the read: a change during it is read next time
	if f.refused || !force && now == f.lastRead && f.twice {
		return
	}
	defer func() { f.last = time.Now() }()
	err := f.read()
	if f.ctx.Err() != nil {
		return // stopped: not a failure of the read
	}
	if errors.Is(err, errBeingCreated) {
		return // looked at again: lastRead stays
	}
	f.failed = err != nil
	if err != nil {
		f.reportOnce("Cannot read " + strings.TrimSpace("Devin session "+f.s.ID) + " (tried again): " + err.Error())
		return
	}
	f.lastRead, f.twice = now, now == f.lastRead
}

// read appends what changed in the session to its log.
func (f *follower) read() error {
	if f.s.ID == "" {
		if beingCreated(f.cfg.Database) {
			return errBeingCreated
		}
	}
	db, err := openDatabase(f.ctx, f.cfg.Database)
	if err != nil {
		return err
	}
	defer db.close()
	if err := f.discover(db); err != nil || f.s.ID == "" {
		return err
	}
	// In the read the messages come from: where Devin says they go on.
	dir, err := db.folder(f.ctx, f.s.ID)
	if err != nil {
		return err
	}
	if !newCheckout(f.cfg.Repo).contains(dir) {
		f.refused = true
		f.cfg.Report(fmt.Sprintf("%s %s any more: it went on in %.200q, which isn't a folder of this checkout, and what is said there isn't sent here. To stream it from then on, quit it and run this in that folder: entire stream devin:%s", NotStreaming, f.s.ID, dir, f.s.ID))
		return nil
	}
	messages, whole, err := db.conversation(f.ctx, f.s.ID, &f.seen)
	if err != nil {
		return err
	}
	if f.sess == nil {
		if err := f.start(); err != nil {
			return err
		}
	}
	shown, missing := snapshots(messages)
	if missing || !whole {
		// Those sent before may still be there: nothing is taken back.
		f.reportOnce("Devin session " + f.s.ID + ": some of its messages can't be read from Devin's database")
	}
	shown, others := belonging(shown, f.log.has, f.s.Launched, f.exited)
	if others > 0 {
		f.reportOnce(NotStreaming + " " + f.s.ID + "'s other messages: what was said before this run started devin, or after it exited, may be from another repository, so it is left out")
	}
	if slices.ContainsFunc(shown, func(s snapshot) bool {
		return slices.ContainsFunc(s.Tools, func(t toolCall) bool { return t.Name == subagentTool })
	}) {
		f.reportOnce(NotStreaming + " " + f.s.ID + "'s subagents: only what they report back to it is sent")
	}
	changed, err := f.log.update(shown, missing || !whole)
	if changed {
		f.sess.Changed()
	}
	return err
}

// discover looks at the sessions Devin created in the session's folder since
// the launch. A new session is the one there once it has a message; were
// there two by then, another Devin runs in the folder and neither is taken.
// Those that appear when the session is known already, and those there before
// that are used again, are reported: the user may have changed to one inside
// Devin (/new, /resume), where only the session's own messages tell.
func (f *follower) discover(db *database) error {
	if f.known == nil {
		return nil
	}
	all, err := db.sessions(f.ctx)
	if err != nil {
		return err
	}
	here, inside := sameDir(f.s.Dir), newCheckout(f.cfg.Repo)
	var found []string
	started := false
	for _, s := range all {
		before, known := f.known[s.id]
		switch {
		case s.id == f.s.ID || before == done:
		case s.hidden && here(s.dir):
		case known:
			if s.active != before && here(s.dir) {
				f.notFollowed(s.id)
			}
		case f.s.ID != "" && !s.started: // nothing to miss yet
		case here(s.dir):
			found = append(found, s.id)
			started = started || s.started
		default:
			f.known[s.id] = done
			if inside.contains(s.dir) && ValidID(s.id) {
				f.reportOnce("Skipping new Devin session " + s.id + ": it runs in another folder of this checkout. To stream it, quit it and run: entire stream devin:" + s.id)
			}
		}
	}
	slices.Sort(found)
	switch {
	case !started:
	case f.s.ID != "":
		for _, id := range found {
			f.notFollowed(id)
		}
	case len(found) > 1:
		f.refused = true
		names := make([]string, 0, len(found))
		for _, id := range found {
			names = append(names, fmt.Sprintf("%.40q", id))
		}
		f.cfg.Report(NotStreaming + ": " + strings.Join(names, " and ") + fmt.Sprintf(" appeared together in %.200q", f.s.Dir) +
			", so which one is this run's can't be told. To stream one, quit it and run: entire stream devin:<session-id>")
	case !ValidID(found[0]):
		f.refused = true
		f.cfg.Report(NotStreaming + fmt.Sprintf(": %.40q is not a session ID that can be streamed", found[0]))
	default:
		f.s.ID = found[0]
	}
	return nil
}

// notFollowed says, once, that session id of the same folder isn't streamed.
func (f *follower) notFollowed(id string) {
	f.known[id] = done
	if ValidID(id) {
		f.cfg.Report(NotStreaming + " " + id + ", used in the same folder since: this run doesn't follow a change of session inside Devin (/new, /resume), nor another devin. To stream it, quit it and run: entire stream devin:" + id)
	}
}

// start starts the stream of the session's log, creating the log first (the
// stream's lock, taken when it opens, keeps a second writer away), then opens
// the log to append to it.
func (f *follower) start() error {
	repo, id := f.cfg.Repo, f.s.ID
	if err := createLog(repo, id); err != nil {
		return err
	}
	sess, err := f.starter.Start(f.ctx, sessionsource.Transcript{
		SessionID:  id,
		Agent:      AgentName,
		CWD:        repo,
		NewAdapter: NewAdapter,
		Open:       func() (*os.File, error) { return openLogRead(repo, id) },
		Edits:      editNaming(repo, f.s.Dir),
	})
	if err != nil {
		return fmt.Errorf("start its stream: %w", err)
	}
	log, err := openLog(repo, id)
	if err != nil {
		sess.Stop()
		return err
	}
	f.sess, f.log = sess, log
	f.cfg.Report("Streaming Devin session " + id)
	f.cfg.Report("Its messages, redacted, are logged to " + logPath(repo, id))
	return nil
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	switch {
	case f.refused && f.sess == nil:
		f.cfg.Report("The Devin session was refused (see above); nothing was streamed.")
		return
	case f.s.ID == "" && !f.failed:
		f.cfg.Report(NotStreaming + fmt.Sprintf(": no new one appeared in %.200q", f.s.Dir) + ". (Sessions kept in files, with DEVIN_SESSION_STORE=files, or in another folder can't be found; DEVIN_* variables reach entire stream only when ENTIRE_PLUGIN_ENV names them, as in ENTIRE_PLUGIN_ENV='DEVIN_SESSIONS_DIR'.)")
		return
	case f.s.ID == "":
		f.cfg.Report(NotStreaming + ": Devin's database can't be read (see above).")
		return
	}
	name := "Devin session " + f.s.ID
	if f.failed {
		f.cfg.Report(NotStreaming + " " + f.s.ID + "'s last changes: its last read failed (see above).")
	}
	if f.sess == nil {
		return
	}
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, name, []sessionsource.Named{{Name: name, Session: f.sess}})
	f.cfg.Report(name + " ended")
}

// stop stops the stream if it started (ended or not) and closes the log.
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.log.close()
	}
}

// editTools are Devin's file tools whose input names the file they change.
// Shell commands (rm, mv, sed -i) are not edits here, nor are notebook_edit
// and apply_patch, whose input has not been recorded.
var editTools = map[string][]string{
	"edit":  {"file_path"},
	"write": {"file_path"},
}

// editNaming is the edit hook of a session that ran in dir, in checkout repo.
// The working folder is left empty when it can't be resolved: sessionsource
// then places no relative path.
func editNaming(repo, dir string) *sessionsource.EditNaming {
	root, err := filepath.EvalSymlinks(repo)
	if err != nil {
		root = repo
	}
	work, err := filepath.EvalSymlinks(dir)
	if err != nil {
		work = ""
	}
	return &sessionsource.EditNaming{Tools: editTools, Root: repo, RootResolved: root, WorkDir: work}
}
