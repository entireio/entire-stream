package codex

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

const (
	// maxStreamID is the longest session ID entire-api takes
	// ([A-Za-z0-9._:-]{1,128}).
	maxStreamID = 128
	// childSep joins a root session's ID and a subagent's thread ID in the
	// subagent's stream ID, as Claude's and OpenCode's subagents are named.
	childSep = ":agent:"
	// maxSpawnLine bounds a rollout line read for a spawn (lineScan), its newline
	// included: a spawn record is a few hundred bytes, while other lines
	// (the tools on offer, a long output) can run to megabytes.
	maxSpawnLine = 1 << 20
)

// childSessionID is the stream ID of root session root's subagent thread
// (a subagent's own subagents are root's children too), or "" when thread
// isn't a Codex thread ID, is root itself, or the ID would be longer than
// entire-api takes.
func childSessionID(root, thread string) string {
	id := root + childSep + thread
	if !ValidID(thread) || thread == root || len(id) > maxStreamID {
		return ""
	}
	return id
}

// subagentNaming names the subagents a session of root's spawns: each
// streams as root's child, and a spawn is named by its task name (else its
// agent path, else the tool's name). A child is spawned once, by the first
// call naming it: Codex names it again in each later call that interacts
// with it, and its card stays on the spawn.
func subagentNaming(root string) *sessionsource.SubagentNaming {
	return &sessionsource.SubagentNaming{
		ChildSessionID: func(thread string) string { return childSessionID(root, thread) },
		Describe:       describeSpawn,
		OnePerChild:    true,
	}
}

// describeSpawn names a Codex tool call: a spawn_agent call by its
// task_name (the response path's arguments), else its agent_path (the item
// path's input, "/root/<task_name>"), else the tool's name. Its task is
// always empty: the one argument that says what the subagent is asked to
// do, message, is encrypted in the rollouts of Codex's own model provider,
// and a plain string can't be told from an encrypted one by its shape, so
// it is never shown.
func describeSpawn(toolName string, input json.RawMessage) (name, task string) {
	var in struct {
		TaskName  string `json:"task_name"`
		AgentPath string `json:"agent_path"`
	}
	_ = json.Unmarshal(input, &in) //nolint:errcheck // a field of another type stays empty
	for _, n := range []string{in.TaskName, in.AgentPath, toolName} {
		if n = strings.TrimSpace(n); n != "" {
			return n, ""
		}
	}
	return "", ""
}

// spawn is a subagent a rollout line names as spawned.
type spawn struct {
	thread string    // the subagent's thread ID
	at     time.Time // the line's timestamp; zero when it has none
}

// subagentActivity is the item type of Codex's spawn records.
var subagentActivity = []byte(`"SubAgentActivity"`)

// spawnOf is the subagent a rollout line names as spawned, if any. Codex (0.172 to 0.176, on the item and the response path alike)
// writes one record per spawn: an event_msg line whose payload is an
// item_completed of a SubAgentActivity item, kind "started", whose
// agent_thread_id is the subagent's thread. Its later "completed" record
// names the same thread and is no spawn. Only the line's own fields are
// read, so a line quoting a record in its text names nothing, and only a
// valid thread ID is named.
func spawnOf(line []byte) (spawn, bool) {
	if !bytes.Contains(line, subagentActivity) {
		return spawn{}, false
	}
	var l struct {
		Timestamp string `json:"timestamp"`
		Type      string `json:"type"`
		Payload   struct {
			Type string `json:"type"`
			Item struct {
				Type          string `json:"type"`
				Kind          string `json:"kind"`
				AgentThreadID string `json:"agent_thread_id"`
			} `json:"item"`
		} `json:"payload"`
	}
	if json.Unmarshal(line, &l) != nil || l.Type != eventMsg || l.Payload.Type != "item_completed" {
		return spawn{}, false
	}
	it := l.Payload.Item
	if it.Type != "SubAgentActivity" || it.Kind != "started" || !ValidID(it.AgentThreadID) {
		return spawn{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, l.Timestamp)
	if err != nil {
		at = time.Time{}
	}
	return spawn{thread: it.AgentThreadID, at: at}, true
}

// printLen bounds the first bytes of a file headPrint keeps.
const printLen = 4 << 10

// headPrint is a file's first bytes as read (up to printLen), to tell a
// file rewritten from its start, even longer than before: Codex only
// appends.
type headPrint struct{ b []byte }

// changed reports whether f's first bytes differ from those noted.
func (h *headPrint) changed(f *os.File) bool {
	if len(h.b) == 0 {
		return false
	}
	buf := make([]byte, len(h.b))
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return false // can't tell: looked at again next time
	}
	return n < len(buf) || !bytes.Equal(buf, h.b) // shorter (EOF) or other bytes
}

// note keeps f's first bytes, of the read bytes of it, up to printLen.
func (h *headPrint) note(f *os.File, read int64) {
	want := min(read, printLen)
	if int64(len(h.b)) >= want {
		return
	}
	buf := make([]byte, want)
	n, _ := f.ReadAt(buf, 0) //nolint:errcheck // what was read is kept
	h.b = buf[:n]
}

// errChildRefused: a spawned subagent's rollout can't be streamed as the
// launcher's child (it names another session or parent, isn't a
// subagent's, or can't be read); never looked for again.
var errChildRefused = errors.New("not streaming the Codex subagent")

// locateChildIn finds the first rollout file of subagent thread, which
// thread launcher spawned (at spawned, the spawn line's time, zero when
// unknown). It looks in the subagent's own day folder, from the time its
// ID holds (a UUIDv7), else from spawned, and the days around it (Codex
// names its folders in its own time zone, which may not be ours), never
// walking from the launcher's day (a resumed session can spawn weeks
// later) and never through a link. The file's session_meta must name
// thread, a subagent's, spawned by launcher. The first file by the name
// found is the one: a link or another non-regular file by it is refused.
// Day folders are listed with list.
//
// Every error wraps either ErrUnknownSession (look again later: the file
// or its session_meta isn't written yet, or a day folder can't be listed
// for now) or errChildRefused (never look again).
func locateChildIn(cfg Config, thread string, spawned time.Time, launcher string, list func(day string) ([]fs.DirEntry, error)) (Rollout, error) {
	if !ValidID(thread) {
		return Rollout{}, fmt.Errorf("codex: %w %q: %w", errChildRefused, thread, ErrInvalidID)
	}
	if !ValidID(launcher) || launcher == thread {
		return Rollout{}, fmt.Errorf("codex: %w %s: its launcher %q is not another Codex thread", errChildRefused, thread, printable(launcher))
	}
	days := childDays(spawn{thread: thread, at: spawned})
	if days == nil {
		return Rollout{}, fmt.Errorf("codex: %w %s: neither its ID nor its spawn line tells when it began", errChildRefused, thread)
	}
	for _, day := range days {
		entries, err := list(day)
		if err != nil {
			return Rollout{}, listError(thread, err)
		}
		for _, e := range entries {
			if firstFileID(e.Name()) != thread {
				continue
			}
			if !e.Type().IsRegular() {
				path := filepath.Join(cfg.CodexHome, rolloutsFolder, filepath.FromSlash(day), e.Name())
				return Rollout{}, fmt.Errorf("codex: %w %s: %s is not a regular file", errChildRefused, thread, printable(path))
			}
			return checkChild(cfg, thread, launcher, day, e.Name())
		}
	}
	return Rollout{}, fmt.Errorf("codex: %w %s: its rollout isn't written yet", ErrUnknownSession, thread)
}

// transient reports whether err, reading a subagent's rollout, is the
// system's (its mode, too many open files): it is read again later. Not
// a rollout, a session_meta too large, a link (localfs's own refusal) are
// refused for good.
func transient(err error) bool {
	var sys *fs.PathError
	return errors.As(err, &sys) && !errors.Is(err, errNotRollout) && !errors.Is(err, errHeaderTooLarge)
}

// otherParentError is locateChildIn's refusal of a subagent's rollout whose
// session_meta names another parent than the launcher asked for.
type otherParentError struct {
	err    error  // wraps errChildRefused
	parent string // the parent the rollout names
}

func (e *otherParentError) Error() string { return e.err.Error() }
func (e *otherParentError) Unwrap() error { return e.err }

// listError is locateChildIn's error for a day folder it can't list: a
// folder of more entries than it reads, or a link (localfs refuses one
// with an error of its own, not the system's), is refused; the system's
// errors (a folder unreadable for now, too many open files) are looked at
// again.
func listError(thread string, err error) error {
	var sys *fs.PathError
	if errors.Is(err, errTooManyEntries) || !errors.As(err, &sys) {
		return fmt.Errorf("codex: %w %s: %w", errChildRefused, thread, err)
	}
	return fmt.Errorf("codex: %w %s: %w", ErrUnknownSession, thread, err)
}

// checkChild verifies the rollout name in day folder day is subagent
// thread's, spawned by launcher (see locateChildIn).
func checkChild(cfg Config, thread, launcher, day, name string) (Rollout, error) {
	path := filepath.Join(cfg.CodexHome, rolloutsFolder, filepath.FromSlash(day), name)
	meta, err := readRolloutMeta(cfg.CodexHome, day, name)
	switch {
	case errors.Is(err, ErrUnknownSession): // session_meta not written yet
		return Rollout{}, fmt.Errorf("codex: subagent %s: %w", thread, err)
	case errors.Is(err, fs.ErrNotExist): // removed since listed
		return Rollout{}, fmt.Errorf("codex: %w %s: its rollout isn't written yet", ErrUnknownSession, thread)
	case err != nil && transient(err):
		return Rollout{}, fmt.Errorf("codex: %w %s: can't read %s for now: %w", ErrUnknownSession, thread, printable(path), err)
	case err != nil:
		return Rollout{}, fmt.Errorf("codex: %w %s: %s: %w", errChildRefused, thread, printable(path), err)
	case meta.ID != thread:
		return Rollout{}, fmt.Errorf("codex: %w %s: %s names session %q", errChildRefused, thread, printable(path), printable(meta.ID))
	case !meta.subagent():
		return Rollout{}, fmt.Errorf("codex: %w %s: %s is not a subagent's", errChildRefused, thread, printable(path))
	case meta.parent() == "": // malformed: never waited for as another parent
		return Rollout{}, fmt.Errorf("codex: %w %s: %s names no parent, or two that differ", errChildRefused, thread, printable(path))
	case meta.parent() != launcher:
		return Rollout{}, &otherParentError{fmt.Errorf("codex: %w %s: %s was spawned by %q, not %s", errChildRefused, thread, printable(path), printable(meta.parent()), launcher), meta.parent()}
	}
	return Rollout{ID: thread, Path: path, CWD: meta.CWD}, nil
}

// maxSubagents bounds the subagents a root session follows in a run (a
// follow), its subagents' own included: those refused or stopped for good
// don't count; those waiting for their rollout or parent do, and so do
// finished ones, until the root ends. Codex's own bound on a session's
// agents. trackedPer and foldersPer bound the rest from it.
const maxSubagents = 256

// child is a subagent the followed session (or one of its subagents)
// spawned, streamed as the root's child.
type child struct {
	thread   string    // its thread ID
	id       string    // its stream ID, childSessionID(root, thread)
	launcher string    // the thread that spawned it: the root's or another subagent's
	spawned  time.Time // the spawn line's time, zero when unknown

	r         Rollout // its first file, once located and verified (r.Path "" until then)
	awaits    string  // the parent its rollout names, followed but not verified yet: waited for
	readErr   error   // the system's error reading its rollout or folder at the last look
	readTold  bool    // that it couldn't be read was said
	day, name string  // its day folder (y/m/d) and file name, once located
	// Its file as the follower reads it: its lines (its turns, the
	// subagents it spawns), the item-path decider fed it (nil once
	// decided) and its first bytes as read, which tell a rewrite from its
	// start (reverified): all are read again from it.
	lines   lineScan
	decider *transcript.CodexItemRolloutDecider
	fed     int64 // bytes fed to decider
	head    headPrint
	live    bool // its file changed during this follow: a turn of it running holds the end

	sess      sessionsource.Session // nil until started
	told      bool                  // that its start failed was said
	dropped   bool                  // refused or stopped for good: never looked at again
	dirty     bool                  // its file changed since the last look
	unwatched bool                  // its day folder couldn't be watched (said): read at every look, watched again
	// While its rollout isn't found or its stream can't start, it is
	// looked at again from next on (or at its file's change), each wait
	// twice the last, from minRetry to maxRetry.
	next time.Time
	wait time.Duration
}

// The bounds of a subagent's wait between looks while its rollout isn't
// found or its stream can't start.
const (
	minRetry = time.Second
	maxRetry = 30 * time.Second
)

// running reports whether a turn of c runs: the last turn mark of its file
// started one, and its file changed during this follow (an earlier run's
// subagent left mid-turn never ends it). Only such a turn holds the
// session's end; one mid-turn but not live isn't closed at the end either
// (endChildren): it may be quiet, not over.
func (c *child) running() bool { return c.lines.running && c.live }

// stopped says what dropping c does to its stream: none started, or
// stopped and left open.
func (c *child) stopped() string {
	if c.sess != nil {
		return "stopped streaming it, the stream stays open"
	}
	return "it is not streamed"
}

// later puts c's next look off: lo after the first failed one, then twice
// the last wait, at most hi.
func (c *child) later(now time.Time, lo, hi time.Duration) {
	c.wait = min(max(2*c.wait, lo), hi)
	c.next = now.Add(c.wait)
}

// due reports whether c is to be looked at on the follow's tick: it isn't
// found or started yet and its wait is over, or its folder isn't watched.
func (c *child) due(now time.Time) bool {
	return !c.dropped && (c.unwatched || c.sess == nil && !now.Before(c.next))
}

// childThreads is the set of thread IDs of the subagents followed (not
// dropped), read by the watch's matchers from its own goroutine.
type childThreads struct {
	mu  sync.Mutex
	ids map[string]bool
}

func (c *childThreads) add(thread string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ids == nil {
		c.ids = map[string]bool{}
	}
	c.ids[thread] = true
}

func (c *childThreads) remove(thread string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.ids, thread)
}

// has reports whether file name is a first file of a subagent followed.
func (c *childThreads) has(name string) bool {
	id := firstFileID(name)
	if c == nil || id == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ids[id]
}

// refusal starts a report that the root's subagent thread isn't streamed.
func (f *rolloutFollower) refusal(thread string) string {
	return NotStreaming + " " + f.r.ID + "'s subagent " + thread
}

// parentOf is subagent c's parent stream: its launcher's, the root's or
// another subagent's.
func (f *rolloutFollower) parentOf(c *child) string {
	if c.launcher == f.r.ID {
		return f.r.ID
	}
	return childSessionID(f.r.ID, c.launcher)
}

// track follows subagent s, spawned by thread launcher, unless it was
// tracked already: a spawn restated, or read again from a file rewritten,
// is the same subagent. Past the limit (followed) it is said once and not
// followed.
func (f *rolloutFollower) track(s spawn, launcher string) {
	if _, ok := f.children[s.thread]; ok || s.thread == f.r.ID {
		return
	}
	if f.followed() >= f.cfg.limits.children {
		f.reportOnce(fmt.Sprintf("Not streaming more Codex subagents of session %s: the limit is %d.", f.r.ID, f.cfg.limits.children))
		return
	}
	if bound := trackedPer * f.cfg.limits.children; len(f.childOrder) >= bound {
		// Those dropped stay tracked (a spawn restated is the same
		// subagent): a file naming many refused ones is bounded too.
		f.reportOnce(fmt.Sprintf("Not following more Codex subagents of session %s: %d were named, those refused included, the bound.", f.r.ID, bound))
		return
	}
	id := childSessionID(f.r.ID, s.thread)
	if id == "" {
		f.reportOnce(fmt.Sprintf("%s: its stream ID would pass entire-api's %d characters.", f.refusal(s.thread), maxStreamID))
		return
	}
	if f.children == nil {
		f.children = map[string]*child{}
	}
	c := &child{thread: s.thread, id: id, launcher: launcher, spawned: s.at, decider: transcript.NewCodexItemRolloutDecider()}
	f.children[s.thread] = c
	f.childOrder = append(f.childOrder, c)
	f.childMoves++
	f.threads.add(s.thread)
	// Its rollout's creation is then an Event: it is found at once, not at
	// its next look.
	for _, day := range childDays(s) {
		_ = f.watchForChild(day) //nolint:errcheck // looked for at its looks all the same
	}
}

// The bounds on what a session's subagents hold, beside the limit on
// those followed (limits.children): the subagents tracked, those dropped
// included, and the day folders watched for them (three a subagent: its
// day and the days either side), each a multiple of the limit.
const (
	trackedPer = 4
	foldersPer = 3
)

// errChildFolders: the day folders watched for subagents reached their
// bound (foldersPer); a subagent's is then read at its looks instead.
var errChildFolders = errors.New("the day folders watched for subagents reached their bound")

// watchForChild watches day folder day for a subagent unless it is
// watched already; past the bound on the folders watched for subagents it
// isn't (errChildFolders).
func (f *rolloutFollower) watchForChild(day string) error {
	if f.folders[day] != nil {
		return nil
	}
	if f.childFolders >= foldersPer*f.cfg.limits.children {
		return errChildFolders
	}
	if err := f.watch(day); err != nil {
		return err
	}
	f.childFolders++
	return nil
}

// followed counts the subagents followed: not dropped (refused or stopped
// for good), those waiting for their rollout or their parent included.
// Codex's own bound on a session's agents bounds them as well.
func (f *rolloutFollower) followed() int {
	n := 0
	for _, c := range f.childOrder {
		if !c.dropped {
			n++
		}
	}
	return n
}

// childDays are the day folders where subagent s's rollout is saved, as
// locateChildIn looks for it: its ID's day (a UUIDv7's time), else its
// spawn's, and the days before and after (a time zone apart, a rollout
// named around midnight); nil when neither tells.
func childDays(s spawn) []string {
	at, ok := idTime(s.thread)
	if !ok {
		if s.at.IsZero() {
			return nil
		}
		at = s.at
	}
	at = at.Local()
	return []string{dayFolder(at), dayFolder(at.AddDate(0, 0, -1)), dayFolder(at.AddDate(0, 0, 1))}
}

// drop stops following subagent c for good, saying msg once, and the
// subagents it launched, theirs too: a subagent streams only below a
// launcher that does. A started one's stream is stopped, left open.
func (f *rolloutFollower) drop(c *child, msg string) {
	c.dropped = true
	f.childMoves++
	if c.sess != nil {
		c.sess.Stop()
		c.sess = nil
	}
	f.threads.remove(c.thread)
	f.reportOnce(msg)
	for _, d := range f.childOrder {
		if d.dropped || d.launcher != c.thread {
			continue
		}
		what := d.stopped()
		f.drop(d, fmt.Sprintf("%s: its launcher, subagent %s, isn't streamed; %s.", f.refusal(d.thread), c.thread, what))
	}
}

// followChildren follows the subagents the session's files spawn, and
// theirs: each spawn record not seen yet tracks a subagent, whose rollout
// is located (looked for again at each look until written; refused for
// good when it isn't the launcher's subagent's), its stream started (a
// start that fails is said once and tried again later) and told of its
// changes. Until it is found and started it is looked at again at its
// file's change or once its wait (later) is over. The session's own files
// are read for spawns once they changed (rootDirty). all looks at every
// file, not only the ones whose change was noted or whose wait is over
// (the end). It reports whether a subagent was tracked, located, started
// or dropped.
func (f *rolloutFollower) followChildren(all bool) (changed bool) {
	// Once the session streamed: while its own stream starts again (a
	// continuation), its subagents stream on.
	if f.chain == nil || !f.streamed {
		return false
	}
	moves := f.childMoves
	now := time.Now()
	f.listings = map[string][]fs.DirEntry{}
	defer func() { f.listings = nil }()
	if f.rootDirty || all {
		f.rootDirty = false
		if _, _, err := f.rootScans.update(f.chain.files, f.chain.open); err != nil {
			f.rootDirty = true // read again at the next look (the chain's own read reports its files' errors)
		}
	}
	for _, s := range f.rootScans.take(f.chain.files) {
		f.track(s, f.r.ID)
	}
	// Subagents tracked here (a subagent's own) are looked at in this pass.
	for i := 0; i < len(f.childOrder); i++ { //nolint:intrange // it grows in the loop
		c := f.childOrder[i]
		if c.dropped || c.sess == nil && !all && !c.dirty && now.Before(c.next) {
			continue
		}
		if c.r.Path == "" && !f.locate(c) {
			c.dirty = false
			c.later(now, f.cfg.limits.minRetry, f.cfg.limits.maxRetry)
			continue
		}
		if c.sess != nil && !c.dirty && !c.unwatched && !all && len(c.lines.spawns) == 0 {
			continue // started, its file unchanged (a rewrite is a change too)
		}
		file, err := f.openFile(c)
		if err != nil {
			file = nil // read at its next change; its stream opens it itself
		}
		f.look(c, file, now)
		if file != nil {
			_ = file.Close()
		}
	}
	return f.childMoves != moves
}

// look is a look at located subagent c, its file opened once for it (nil
// when it can't be: read at its next change): its file verified again if
// rewritten, decided, its stream started (or told of the change), and its
// spawns tracked.
func (f *rolloutFollower) look(c *child, file *os.File, now time.Time) {
	if file != nil && !f.reverified(c, file) {
		return
	}
	if c.unwatched {
		f.watchChild(c)
	}
	c.dirty = false
	if f.itemPath(c, file, false) {
		return
	}
	if c.sess == nil && !f.startChild(c) {
		c.later(now, f.cfg.limits.minRetry, f.cfg.limits.maxRetry)
		return
	}
	c.sess.Changed()
	if file != nil {
		_ = c.lines.update(file) //nolint:errcheck // read again at its next change
		c.head.note(file, c.lines.off)
	}
	for _, s := range c.lines.take() {
		f.track(s, c.thread)
	}
}

// locate looks for subagent c's rollout; it reports whether it is found.
// One not written yet is looked for again at the next look; one that isn't
// c's launcher's subagent's is refused for good.
func (f *rolloutFollower) locate(c *child) bool {
	c.awaits, c.readErr = "", nil
	r, err := locateChildIn(f.cfg, c.thread, c.spawned, c.launcher, f.listDay)
	var other *otherParentError
	if errors.As(err, &other) {
		// Named first by another rollout than its launcher's (a sibling's
		// spawn read first, a fork's copied lines): its launcher is the one
		// its rollout names, when that is the root or a subagent verified.
		switch launcher, lerr := f.launcherOf(other.parent, c.thread); {
		case errors.Is(lerr, ErrUnknownSession):
			c.awaits = other.parent
			return false
		case lerr == nil:
			c.launcher = launcher
			r, err = locateChildIn(f.cfg, c.thread, c.spawned, c.launcher, f.listDay)
		}
	}
	var sys *fs.PathError
	switch {
	case errors.Is(err, errChildRefused):
		f.drop(c, fmt.Sprintf("%s: %v", f.refusal(c.thread), err))
		return false
	case errors.As(err, &sys): // found, can't be read for now: said once
		if !c.readTold {
			c.readTold = true
			f.cfg.report(fmt.Sprintf("Codex subagent %s: can't read its saved file for now (%v); reading it again shortly", c.thread, sys))
		}
		c.readErr = sys
		return false
	case err != nil:
		return false
	}
	day, err := rolloutDay(f.cfg.CodexHome, r.Path)
	if err != nil {
		f.drop(c, fmt.Sprintf("%s: %v", f.refusal(c.thread), err))
		return false
	}
	c.r, c.day, c.name = r, day, filepath.Base(r.Path)
	f.childMoves++
	f.watchChild(c)
	// Those waiting for it are looked for again now, not after their wait:
	// a chain named in reverse is found in one look. One looked at before
	// it in this look starts at the next tick.
	for _, d := range f.childOrder {
		if !d.dropped && d.r.Path == "" && d.awaits == c.thread {
			d.next = time.Time{}
			f.locate(d)
		}
	}
	return true
}

// listDay lists day folder day once per look at the subagents (listings):
// many subagents saved in one busy folder cost one listing, not one each.
// An error isn't kept: the next subagent lists it again.
func (f *rolloutFollower) listDay(day string) ([]fs.DirEntry, error) {
	if e, ok := f.listings[day]; ok {
		return e, nil
	}
	e, err := readDayFolder(f.cfg.CodexHome, day)
	if err == nil && f.listings != nil {
		f.listings[day] = e
	}
	return e, err
}

// launcherOf is the launcher thread for a subagent (thread)
// whose rollout names parent: the root, or a subagent followed and
// verified (located: its own rollout names its launcher, back to the
// root), other than itself. Any other parent, followed but not verified
// yet or not followed yet (named later, by a file not read yet), is waited
// for (ErrUnknownSession): two rollouts naming each other, or one naming a
// foreign session's subagent, never verify. A parent dropped, or the
// subagent itself, is refused (errChildRefused).
func (f *rolloutFollower) launcherOf(parent, thread string) (string, error) {
	if parent == f.r.ID {
		return f.r.ID, nil
	}
	p := f.children[parent]
	switch {
	case parent == thread || p != nil && p.dropped:
		return "", fmt.Errorf("codex: %w %s: its parent %s isn't a subagent streamed", errChildRefused, thread, parent)
	case p == nil || p.r.Path == "":
		return "", fmt.Errorf("codex: %w %s: its parent %s isn't verified yet", ErrUnknownSession, thread, parent)
	}
	return p.thread, nil
}

// reverified reports whether located subagent c's rollout (file) is still
// its: one rewritten from its start (its first bytes as read differ) is
// read again from its start (its lines, its decision), verified again
// (checkChild), and c dropped, its subagents too, unless it still is: the
// rewritten content is never streamed.
func (f *rolloutFollower) reverified(c *child, file *os.File) bool {
	if !c.head.changed(file) {
		return true
	}
	c.lines, c.head, c.fed = lineScan{}, headPrint{}, 0
	c.decider = transcript.NewCodexItemRolloutDecider()
	_, err := checkChild(f.cfg, c.thread, c.launcher, c.day, c.name)
	if err == nil {
		return true
	}
	what := c.stopped()
	f.drop(c, fmt.Sprintf("%s: its saved file was rewritten and isn't its own any more (%v); %s.", f.refusal(c.thread), err, what))
	return false
}

// openFile opens located subagent c's rollout for the follower's own
// reads (its stream opens it itself: openChild).
func (f *rolloutFollower) openFile(c *child) (*os.File, error) {
	if f.cfg.limits.opened != nil {
		f.cfg.limits.opened(c.name)
	}
	return openRollout(f.cfg.CodexHome, c.day, c.name)
}

// watchChild watches located subagent c's day folder. While it can't, c is
// unwatched (said once): its file is read at every look, each tick, and the
// watch tried again.
func (f *rolloutFollower) watchChild(c *child) {
	if err := f.watchForChild(c.day); err != nil {
		if !c.unwatched {
			c.unwatched = true
			f.cfg.report(fmt.Sprintf("Codex subagent %s: can't watch its folder (%v); its file is read every second until it can be", c.thread, err))
		}
		return
	}
	c.unwatched = false
}

// startChild starts subagent c's stream, from its first file, with the
// response_item adapter its rollout takes. A failure is said once, as a
// retry, and the start tried again at the next look.
func (f *rolloutFollower) startChild(c *child) bool {
	home, day, name, thread, launcher := f.cfg.CodexHome, c.day, c.name, c.thread, c.launcher
	tr := sessionsource.Transcript{
		SessionID:       c.id,
		ParentSessionID: f.parentOf(c),
		Agent:           AgentName,
		CWD:             f.cfg.Repo,
		NewAdapter:      subagentAdapter,
		Open:            func() (*os.File, error) { return openChild(home, day, name, thread, launcher) },
		FormatTag:       formatRollout,
		Edits:           editNaming(f.cfg.Repo, c.r.CWD),
		Subagents:       subagentNaming(f.r.ID),
	}
	sess, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		if f.ctx.Err() == nil && !c.told {
			c.told = true
			f.cfg.report(fmt.Sprintf("Cannot stream Codex subagent %s yet (tried again shortly): %v", c.thread, err))
		}
		return false
	}
	c.sess = sess
	f.childMoves++
	f.cfg.report("Streaming Codex subagent " + c.thread + " of " + c.launcher)
	return true
}

// sessionAdapter reads a session's saved rollout, as its stream does; a
// subagent's takes the response_item path (subagentAdapter).
func sessionAdapter() sessionsource.Adapter { return transcript.NewCodexRolloutAdapter() }

// subagentAdapter reads a subagent's saved rollout, as its stream does: a
// subagent's rollout takes the response_item path.
func subagentAdapter() sessionsource.Adapter { return transcript.NewCodexResponseRolloutAdapter() }

// RolloutAdapter is the adapter entire stream codex streams a saved rollout
// with, by its session_meta (r's first line): a subagent's
// (subagentAdapter), else a session's (sessionAdapter). For a tool that
// replays a rollout as the stream reads it (stream-replay).
func RolloutAdapter(r io.Reader) (func() sessionsource.Adapter, error) {
	meta, err := readMeta(r)
	if err != nil {
		return nil, fmt.Errorf("codex: the rollout's session_meta: %w", err)
	}
	if meta.subagent() {
		return subagentAdapter, nil
	}
	return sessionAdapter, nil
}

// errNotTheChild: a subagent's rollout, opened to stream it, no longer
// names the subagent and its launcher (rewritten as another session's).
var errNotTheChild = errors.New("codex: the subagent's saved file is another session's now")

// openChild opens subagent thread's rollout (in day folder day, file name)
// for its stream, launched by launcher: every open its stream makes (its
// start, a reread, a new stream over a file rewritten, a reopen) checks the
// file's session_meta, read through the handle returned, still names thread,
// a subagent's, spawned by launcher. A file that doesn't (or whose
// session_meta can't be read) isn't returned: the stream reads nothing of
// it, and stops once the open has failed for sessionsource's wait (a
// rewrite caught half written gets that long), its stream left open.
func openChild(home, day, name, thread, launcher string) (*os.File, error) {
	f, err := openRollout(home, day, name)
	if err != nil {
		return nil, err
	}
	meta, err := readMeta(io.NewSectionReader(f, 0, maxRolloutHeader+1)) // ReadAt: f stays at its start
	switch {
	case err != nil:
		err = fmt.Errorf("codex: subagent %s: %w", thread, err)
	case meta.ID != thread || !meta.subagent() || meta.parent() != launcher:
		err = fmt.Errorf("%w (subagent %s, launched by %s)", errNotTheChild, thread, launcher)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// itemPath feeds subagent c's decider what it hasn't read of c's file
// (file, nil when it can't be opened; up to maxDecide) and reports whether
// the rollout takes the item path, which the response_item adapter c
// streams with doesn't read: c is then stopped for good, said once (a
// Codex that saves its subagents' turns as items needs another adapter).
// final flushes the decider: the file is complete. Once decided, nothing
// is read.
func (f *rolloutFollower) itemPath(c *child, file *os.File, final bool) bool {
	if c.decider == nil {
		return false // decided: the response_item path
	}
	var item, decided bool
	if file != nil {
		var err error
		item, decided, err = feedDecider(c.decider, file, &c.fed)
		if errors.Is(err, errTooLargeToDecide) {
			decided = true // undecided past what is read to decide: the response_item path, as Convert takes
		}
	}
	if !decided && final {
		item, decided = c.decider.Flush()
	}
	if !decided {
		return false
	}
	c.decider = nil
	if !item {
		return false
	}
	what := c.stopped()
	f.drop(c, fmt.Sprintf("%s: its saved file takes the item path, which a Codex subagent's stream doesn't read (a newer Codex); %s.", f.refusal(c.thread), what))
	return true
}

// finalItemPath is itemPath at the end (the file complete), its file
// opened only while c is undecided.
func (f *rolloutFollower) finalItemPath(c *child) bool {
	if c.decider == nil {
		return false
	}
	file, err := f.openFile(c)
	if err != nil {
		return f.itemPath(c, nil, true) // decided by what was read
	}
	defer file.Close()
	return f.itemPath(c, file, true)
}

// childrenDue is whether a subagent is to be looked at on the follow's
// tick (child.due).
func (f *rolloutFollower) childrenDue(now time.Time) bool {
	for _, c := range f.childOrder {
		if c.due(now) {
			return true
		}
	}
	return false
}

// endChildren is the subagents' part of the end: every subagent is looked
// at once more (the files are final: an undecided rollout takes the
// response_item path), each one not streaming is said, and the started
// ones are returned for End, by name, but those whose file ends mid-turn:
// stopped, left open, and said (a resume streams the rest).
func (f *rolloutFollower) endChildren() []sessionsource.Named {
	f.childrenSaid = true
	// Looked at until nothing changes (a parent found late in a look lets
	// the subagent waiting for it start at the next). Each look but the
	// last tracks, locates, starts or drops one more subagent, at most four
	// changes each (a stream stops only as its subagent is dropped), and the
	// files, final now, name finitely many: the looks are bounded.
	for i := 0; i <= 4*len(f.childOrder); i++ {
		if !f.followChildren(true) {
			break
		}
	}
	f.childTurns()
	var named []sessionsource.Named
	for _, c := range f.childOrder {
		switch {
		case c.dropped:
		case c.sess != nil && c.running():
			// Only after a Ctrl-C (the drain waits for every turn): the rest
			// of its turn isn't streamed, its stream isn't closed mid-turn.
			c.sess.Stop()
			c.sess = nil
			if !slices.Contains(f.saidKids, c.thread) { // the Ctrl-C's line named it
				f.cfg.report(fmt.Sprintf("Codex subagent %s: its turn still runs; stopped streaming and left the stream open ('entire stream codex -- resume %s' streams the rest)", c.thread, f.r.ID))
			}
		case c.sess != nil && c.lines.running:
			// Mid-turn but not live: unchanged since before the follow
			// began. It held nothing (an earlier run's, Codex killed
			// mid-subagent, would hold the end for good), but it may be a
			// subagent Codex still runs in the background, quiet in a long
			// command since before a resume: its stream is never closed
			// while its turn may run (its later writes would never stream),
			// it is stopped, left open.
			c.sess.Stop()
			c.sess = nil
			f.cfg.report(fmt.Sprintf("Codex subagent %s: its saved file ends mid-turn, unchanged since this stream began, so its turn may still run (a long command) or was cut off (codex killed); stopped streaming and left the stream open ('entire stream codex -- resume %s' streams the rest)", c.thread, f.r.ID))
		case c.sess != nil:
			if !f.finalItemPath(c) {
				named = append(named, sessionsource.Named{Name: "Codex subagent " + c.thread, Session: c.sess})
			}
		default:
			f.unstarted(c)
		}
	}
	return named
}

// childTurns reads what the files of the subagents found gained
// (lineScan; a file rewritten from its start is read again from it at its
// next look, reverified) and returns the threads of those whose turn
// still runs and how many bytes of their files were read in all. A file
// that can't be read keeps what it had. Only a subagent live in this run
// (child.running) has a turn running: one whose file an earlier run left
// mid-turn (Codex killed mid-subagent) and that hasn't changed since the
// follow began holds nothing.
func (f *rolloutFollower) childTurns() (running []string, read int64) {
	for _, c := range f.childOrder {
		if c.dropped || c.r.Path == "" {
			continue
		}
		if file, err := f.openFile(c); err == nil {
			if st, err := file.Stat(); err == nil {
				c.live = c.live || !st.ModTime().Before(f.began)
			}
			_ = c.lines.update(file) //nolint:errcheck // read again at the next look
			_ = file.Close()
		}
		if c.running() {
			running = append(running, c.thread)
		}
		read += c.lines.off
	}
	return running, read
}

// unstarted says, at the end, why subagent c (not started) was never
// streamed.
func (f *rolloutFollower) unstarted(c *child) {
	switch {
	case c.r.Path != "" && c.told: // located, its start failed (said)
		f.cfg.report(f.refusal(c.thread) + ": it could not be started (see above).")
		return
	case c.r.Path != "": // located, its start failed as the follow was cancelled
		f.cfg.report(f.refusal(c.thread) + ": it could not be started.")
		return
	case c.readErr != nil:
		f.cfg.report(fmt.Sprintf("%s: it couldn't be read: %v.", f.refusal(c.thread), c.readErr))
		return
	case c.awaits != "" && f.children[c.awaits] != nil: // a subagent tracked, never located
		f.cfg.report(fmt.Sprintf("%s: it waits for its parent %s, not verified yet.", f.refusal(c.thread), c.awaits))
		return
	case c.awaits != "":
		f.cfg.report(fmt.Sprintf("%s: its saved file names %s as its parent, which isn't this session or one of its subagents.", f.refusal(c.thread), c.awaits))
		return
	}
	f.cfg.report(f.refusal(c.thread) + ": its saved file was never found.")
}

// leaveChildren is the subagents' part of an end where the session's own
// stream can't be ended (see finish): each started subagent's stream is
// stopped, left open, and said so; each other one is said as at the end.
// Their end is said once.
func (f *rolloutFollower) leaveChildren() {
	if f.childrenSaid {
		return
	}
	f.childrenSaid = true
	for _, c := range f.childOrder {
		switch {
		case c.dropped:
		case c.sess != nil && slices.Contains(f.saidKids, c.thread): // the drain's line named it
			c.sess.Stop()
			c.sess = nil
		case c.sess != nil:
			c.sess.Stop()
			c.sess = nil
			f.cfg.report(fmt.Sprintf("Codex subagent %s: stopped streaming with its session (its session's follow stopped); its stream stays open ('entire stream codex -- resume %s' resumes it)", c.thread, f.r.ID))
		default:
			f.unstarted(c)
		}
	}
}

// stopChildren stops every subagent's stream, leaving it open.
func (f *rolloutFollower) stopChildren() {
	for _, c := range f.childOrder {
		if c.sess != nil {
			c.sess.Stop()
			c.sess = nil
		}
	}
}

// turnsRunning is whose turns still run: the root's, its subagents' (by
// thread).
type turnsRunning struct {
	root bool
	kids []string
}

// what names the turns running, the root's as own ("the turn", "its
// turn") alone or as the session's own beside its subagents', the
// subagents' by thread (up to three, else counted); plural tells whether
// it names more than one.
func (r turnsRunning) what(own string) (what string, plural bool) {
	var parts []string
	if r.root && len(r.kids) > 0 {
		own = "the session's own turn"
	}
	if r.root {
		parts = append(parts, own)
	}
	switch n := len(r.kids); {
	case n == 1:
		parts = append(parts, "subagent "+r.kids[0]+"'s turn")
	case n > 1 && n <= 3:
		parts = append(parts, "the turns of subagents "+andList(r.kids))
	case n > 3:
		parts = append(parts, fmt.Sprintf("the turns of %d subagents", n))
	}
	return strings.Join(parts, " and "), len(parts) > 1 || len(r.kids) > 1
}

// kidsStopped says the subagents whose turns run are stopped, their
// streams left open ("" when none runs).
func (r turnsRunning) kidsStopped() string {
	switch n := len(r.kids); {
	case n == 0:
		return ""
	case n == 1:
		return "subagent " + r.kids[0] + " is stopped, its stream left open"
	case n <= 3:
		return "subagents " + andList(r.kids) + " are stopped, their streams left open"
	default:
		return fmt.Sprintf("those %d subagents are stopped, their streams left open", n)
	}
}

// andList joins s as "a", "a and b", "a, b and c".
func andList(s []string) string {
	if len(s) < 2 {
		return strings.Join(s, "")
	}
	return strings.Join(s[:len(s)-1], ", ") + " and " + s[len(s)-1]
}
