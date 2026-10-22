// Package claude finds opted-in Claude Code sessions of one checkout and
// notices when their transcripts change, through Claude's hooks and native
// file notifications. It hands each transcript, with the CLI's Claude adapter,
// to sessionsource. It owns only where Claude's transcripts are and when they
// change: it knows nothing about the stream protocol, event shapes or
// remote HTTP (net/http serves the loopback hook receiver and sends to it
// from `entire live hook`, nothing else).
package claude

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/entireio/cli/transcript"
	"github.com/fsnotify/fsnotify"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// AgentName is session.open's agent name for Claude sessions.
const AgentName = "Claude Code"

// Config configures Run.
type Config struct {
	// Repo is the checkout root, absolute. Claude sessions launched in it or
	// in any directory inside it are streamed.
	Repo       string
	ClaudeHome string // Claude's config directory (~/.claude), absolute
	// Ready receives the value of Env (http://127.0.0.1:PORT/live-hook#TOKEN)
	// once the hook receiver listens: only Claude processes started with it
	// are streamed. Nil discards it.
	Ready func(env string)
	// HookState is the file that keeps the hook receiver's port and token and
	// the opted-in sessions whose stream isn't closed yet across restarts, e.g.
	// <checkout>/.entire/tmp/claude-hooks.json (written 0600, atomically; its
	// directory is created 0700). A restarted observer listens on the same
	// port with the same token, so Claude processes started with the previous
	// Env value keep delivering their hooks, and streams those sessions again
	// at once (ending again those Claude had ended). Keeping it out of git is the caller's job. Empty persists
	// nothing: every run has a new endpoint.
	HookState string
	// Active, if set, is called with the number of root sessions that got a
	// hook in this run and have had no SessionEnd since, whenever it changes
	// (first with 0 once the receiver listens). A caller that launched
	// Claude waits for 0 after Claude exits: its SessionEnd arrived.
	Active func(n int)
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, when ctx ends, sending what the sessions Claude
	// ended (SessionEnd received) still have, session.close included. Zero
	// means 5 s.
	FinalFlush time.Duration
}

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const (
	// changeDelay coalesces a burst of hooks and writes into one Changed.
	changeDelay = 250 * time.Millisecond
	// endQuiet is how long a session must be quiet after SessionEnd before it
	// is ended: Claude may still flush its transcript after the hook.
	endQuiet = 750 * time.Millisecond
	// endSettleMax bounds that wait when writes keep coming.
	endSettleMax = 5 * time.Second
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second

	maxRootSessions     = 64
	maxSubagentSessions = 256
	// maxProjectStores bounds the Claude project directories watched at once
	// (one per launch directory with a session, the checkout root's always).
	maxProjectStores = 32
	hookQueue        = 128
)

// Run streams the checkout's opted-in Claude sessions, and their subagents,
// until ctx ends. A session is started on sessions when an opted-in hook
// names it and its transcript exists; hooks and file writes then report
// changes, and Claude's SessionEnd ends it. Sessions opted in before a
// restart (Config.HookState) are started again at once. When ctx ends, the
// hooks the receiver already accepted are applied, then the sessions Claude
// ended are flushed within Config.FinalFlush, every session
// is stopped (one without a SessionEnd is never ended: its stream stays open
// for a resume) and Run returns nil. It returns an error when the hook
// receiver or the file watch fails. Idle sessions have no timers and no file
// reads.
func Run(ctx context.Context, cfg Config, sessions Starter) error {
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	if cfg.Ready == nil {
		cfg.Ready = func(string) {}
	}
	project, err := projectStore(cfg.ClaudeHome, cfg.Repo)
	if err != nil {
		return err
	}
	watch, err := newDirectoryWatch(project)
	if err != nil {
		return err
	}
	defer func() { _ = watch.close() }()
	repo := newCheckout(cfg.Repo)
	state := loadHookState(cfg.HookState, repo, cfg.Report)
	listener, token, err := state.listen(ctx)
	if err != nil {
		return err
	}
	hooks := make(chan hookEvent, hookQueue)
	refused := make(chan string, 8)
	server := &http.Server{
		Handler:           hookHandler(token, repo, hooks, refused),
		ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, IdleTimeout: time.Second,
		MaxHeaderBytes: 8 << 10,
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	defer server.Close()

	a := &agent{
		ctx: ctx, cfg: cfg, starter: sessions, repo: repo, project: project, watch: watch, state: state,
		stores: map[string]*store{project.dir: project},
		roots:  map[string]*session{}, bySubagents: map[*store]*session{}, reported: map[string]bool{},
		active: -1, closed: make(chan closedSession),
	}
	defer a.stopAll()
	if err := a.restore(); err != nil {
		return err
	}
	a.notifyActive()
	cfg.Ready("http://" + listener.Addr().String() + HookPath + "#" + token)
	if err := a.loop(hooks, refused, served); err != nil {
		return err
	}
	// Accept nothing more, after the requests being handled are answered.
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	_ = server.Shutdown(shutdown) //nolint:errcheck,contextcheck // requests unanswered after a second are cut: never accepted. Run's context has ended
	return a.drain(hooks)
}

// session is one transcript: a root session or a subagent.
type session struct {
	id    string
	name  string // transcript file name in store
	store *store
	root  *session // subagent: its root session

	sess    sessionsource.Session // nil until started
	restart bool                  // started again (a resume): the next start replaces sess
	ended   bool                  // Ended was called, or the session ended before its transcript existed
	// Root sessions: opted in before a restart (HookState), and whether a
	// hook named it in this run.
	restored, hooked bool

	changeAt time.Time // a debounced Changed is due (zero: none)

	// Root sessions.
	subagents    *store
	children     map[string]*session // by agent ID
	endAt, endBy time.Time           // a SessionEnd settling: quiet until endAt, at most until endBy

	// Subagents.
	stopSeen bool // its SubagentStop was reported
}

// agent is Run's state, owned by its loop goroutine.
type agent struct {
	ctx         context.Context // Run's: bounds every Start until it ends
	cfg         Config
	starter     Starter
	repo        checkout
	project     *store            // the checkout root's project store, always watched
	stores      map[string]*store // watched project stores by directory, project's included
	watch       *directoryWatch
	roots       map[string]*session // by session ID
	bySubagents map[*store]*session // watched subagent stores → their root
	children    int                 // subagent sessions tracked
	reported    map[string]bool     // messages reported once
	state       *hookState          // the persisted endpoint and opted-in roots
	active      int                 // the last count given to cfg.Active; -1: none yet
	closed      chan closedSession  // an ended root's flush after Ended succeeded
}

// closedSession is an ended root session whose stream has its session.close
// acked.
type closedSession struct {
	id   string
	sess sessionsource.Session
}

func (a *agent) loop(hooks <-chan hookEvent, refused <-chan string, served <-chan error) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		// A nil channel disables the timer arm completely while all
		// sessions are idle.
		var due <-chan time.Time
		if next := a.nextDue(); !next.IsZero() {
			timer.Reset(time.Until(next))
			due = timer.C
		} else {
			timer.Stop()
		}
		select {
		case <-a.ctx.Done():
			return nil
		case err := <-served:
			return fmt.Errorf("claude: the hook receiver stopped: %w", err)
		case e := <-hooks:
			// A hook also reconciles a directory created before its
			// notification arrived.
			if err := a.apply(e); err != nil {
				return err
			}
		case report := <-refused:
			a.reportOnce(report)
		case event, ok := <-a.watch.watcher.Events:
			if !ok {
				return errors.New("claude: the file watcher stopped; restart 'entire live claude'")
			}
			changes, err := a.watch.changed(event)
			if err != nil {
				return err
			}
			a.reconcile(changes)
		case err, ok := <-a.watch.watcher.Errors:
			if !ok {
				return errors.New("claude: the file watcher stopped; restart 'entire live claude'")
			}
			if err := a.recover(err); err != nil {
				return err
			}
		case <-due:
			a.fire(time.Now())
			a.notifyActive()
		case c := <-a.closed:
			a.streamClosed(c)
		}
	}
}

// reportOnce reports msg the first time it is seen. The set is bounded:
// past it, repeats may be reported again rather than memory growing.
func (a *agent) reportOnce(msg string) {
	if a.reported[msg] {
		return
	}
	if len(a.reported) >= 256 {
		clear(a.reported)
	}
	a.reported[msg] = true
	a.cfg.Report(msg)
}

// apply handles one accepted hook event. A hook also reconciles a directory
// created before its notification arrived.
func (a *agent) apply(e hookEvent) error {
	if err := a.refresh(); err != nil {
		return err
	}
	if err := a.hook(e); err != nil {
		return err
	}
	a.notifyActive()
	return nil
}

// drain applies the hook events the receiver accepted (answered 202) but the
// loop hasn't taken yet, once Run's context ended and the receiver no longer
// accepts any: a SessionEnd Claude sent just before exiting still ends its
// session.
func (a *agent) drain(hooks <-chan hookEvent) error {
	for {
		select {
		case e := <-hooks:
			if err := a.apply(e); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

func (a *agent) refresh() error {
	changed, err := a.watch.refresh()
	if err != nil || !changed {
		return err
	}
	a.reconcile(a.watch.allChanges())
	return nil
}

// recover handles a watcher error: an overflow may have hidden any change,
// so everything is reconciled; anything else is fatal (no polling fallback).
func (a *agent) recover(err error) error {
	if !errors.Is(err, fsnotify.ErrEventOverflow) {
		return fmt.Errorf("claude: the file watcher failed (no polling fallback): %w", err)
	}
	a.cfg.Report("File notifications overflowed; rechecking the observed Claude transcripts.")
	if _, err := a.watch.refresh(); err != nil {
		return err
	}
	a.reconcile(a.watch.allChanges())
	return nil
}

// hook applies one accepted hook event.
func (a *agent) hook(e hookEvent) error {
	if _, _, ok := fileOf(a.project, e.SessionID); !ok {
		a.reportOnce("Ignored a Claude hook: invalid session ID.")
		return nil
	}
	r := a.roots[e.SessionID]
	st := a.storeOf(e, r)
	if st == nil {
		a.reportOnce("Ignored a Claude hook: its transcript is not in this checkout's Claude project directories (" + filepath.Join(a.cfg.ClaudeHome, "projects") + ", one per directory Claude was launched in).")
		return nil
	}
	name, _, _ := fileOf(st, e.SessionID)
	var err error
	if r != nil && r.ended && e.Kind != hookSessionStart {
		return nil // a late or repeated event of an ended session
	}
	now := time.Now()
	switch {
	case r == nil:
		if r, err = a.register(e.SessionID, name, st); err != nil || r == nil {
			return err
		}
		a.wake(r, now)
		a.discover(r)
	case e.Kind == hookSessionStart:
		if r.ended {
			// Claude resumed the session: start it again (livestream decides
			// between resuming its stream and a new one).
			if err := a.reopen(r); err != nil {
				return err
			}
		}
		a.discover(r)
	}
	r.hooked = true
	switch e.Kind {
	case hookSessionStart:
		r.endAt, r.endBy = time.Time{}, time.Time{}
		a.wake(r, now)
	case hookSessionEnd:
		a.wake(r, now)
		if r.endAt.IsZero() {
			r.endAt, r.endBy = now.Add(endQuiet), now.Add(endSettleMax)
		}
	case hookSubagentStart, hookSubagentStop:
		a.subagentHook(r, e, now)
	default: // UserPromptSubmit, Stop, StopFailure
		a.wake(r, now)
	}
	return nil
}

func (a *agent) subagentHook(r *session, e hookEvent, now time.Time) {
	_, path, ok := fileOf(r.subagents, e.AgentID)
	if !ok || (e.AgentTranscript != "" && path != filepath.Clean(e.AgentTranscript)) {
		a.reportOnce("Ignored a Claude subagent hook: invalid agent ID or transcript path.")
		return
	}
	c := r.children[e.AgentID]
	if c == nil {
		if c = a.child(r, e.AgentID); c == nil {
			return
		}
	}
	if e.Kind == hookSubagentStart {
		if c.ended {
			c.ended, c.restart = false, c.sess != nil
		}
		c.stopSeen = false
	} else {
		c.stopSeen = true
	}
	a.wake(c, now)
	a.wake(r, now)
}

// storeOf is the project store holding the transcript e names, derived
// from the checkout, never from the hook's path: an opted-in root r's own
// store; else that of e's directory, or of one of its parents up to the
// checkout root (Claude may have changed directory since its launch); for a
// subagent hook (whose cwd may be a worktree), else a watched store. Nil
// when the transcript is in none of them.
func (a *agent) storeOf(e hookEvent, r *session) *store {
	if r != nil {
		if r.store.holds(e.SessionID, e.Transcript) {
			return r.store
		}
		return nil
	}
	for _, dir := range a.repo.dirs(e.Repo) {
		st, err := projectStore(a.cfg.ClaudeHome, dir)
		if err != nil || !st.holds(e.SessionID, e.Transcript) {
			continue
		}
		if known := a.stores[st.dir]; known != nil {
			return known
		}
		return st
	}
	if e.subagent() {
		for _, st := range a.stores {
			if st.holds(e.SessionID, e.Transcript) {
				return st
			}
		}
	}
	return nil
}

// useStore watches project store st, unless it is already watched (then it
// returns the watched one). Nil means it can't be (the limit was reached,
// or it can't be watched, e.g. it is a symbolic link; reported).
func (a *agent) useStore(st *store) *store {
	if known := a.stores[st.dir]; known != nil {
		return known
	}
	if len(a.stores) >= maxProjectStores {
		a.evictEnded()
		a.pruneStores()
	}
	if len(a.stores) >= maxProjectStores {
		a.reportOnce(fmt.Sprintf("Not streaming Claude sessions in more directories: the limit is %d Claude project directories at once; restart 'entire live claude'.", maxProjectStores))
		return nil
	}
	if err := a.watch.add(st); err != nil {
		a.reportOnce(fmt.Sprintf("Not streaming Claude sessions in %q: cannot watch its Claude project directory: %v", st.launch, err))
		return nil
	}
	a.stores[st.dir] = st
	return st
}

// pruneStores stops watching the project stores no tracked root uses
// (except the checkout root's).
func (a *agent) pruneStores() {
	used := map[*store]bool{a.project: true}
	for _, r := range a.roots {
		used[r.store] = true
	}
	for dir, st := range a.stores {
		if used[st] {
			continue
		}
		delete(a.stores, dir)
		if err := a.watch.drop(st); err != nil {
			a.reportOnce("Claude project directory " + st.dir + ": " + err.Error())
		}
	}
}

// fileOf is s.file(id), with ok false for an invalid ID.
func fileOf(s *store, id string) (name, path string, ok bool) {
	name, path, err := s.file(id)
	return name, path, err == nil
}

// register opts a root session in, its transcript name in project store st,
// and saves it in the hook state; it watches st and its subagents directory.
// A nil session means a limit was reached or st can't be watched (reported).
func (a *agent) register(id, name string, st *store) (*session, error) {
	if len(a.roots) >= maxRootSessions {
		a.evictEnded()
	}
	if len(a.roots) >= maxRootSessions {
		a.evictRestored()
	}
	if len(a.roots) >= maxRootSessions {
		a.reportOnce(fmt.Sprintf("Not streaming more Claude sessions: the limit is %d at once; restart 'entire live claude'.", maxRootSessions))
		return nil, nil //nolint:nilnil // limit reached, reported: the hook is ignored
	}
	if st = a.useStore(st); st == nil {
		return nil, nil //nolint:nilnil // reported: the hook is ignored
	}
	subagents, err := st.subagents(id)
	if err != nil {
		return nil, err
	}
	r := &session{id: id, name: name, store: st, subagents: subagents, children: map[string]*session{}}
	a.roots[id] = r
	a.state.add(id, st.launch)
	a.cfg.Report("Streaming Claude session " + id)
	// Subscribe before listing children or reading anything.
	if err := a.watchSubagents(r); err != nil {
		return nil, err
	}
	return r, nil
}

func (a *agent) watchSubagents(r *session) error {
	if err := a.watch.add(r.subagents); err != nil {
		return err
	}
	a.bySubagents[r.subagents] = r
	return nil
}

// reopen makes an ended root live again after Claude resumed it. Its ended
// subagents stay ended unless a SubagentStart names them.
func (a *agent) reopen(r *session) error {
	r.ended, r.restart = false, r.sess != nil
	a.state.add(r.id, r.store.launch)
	a.state.setEnded(r.id, false)
	a.cfg.Report("Streaming Claude session " + r.id + " again")
	return a.watchSubagents(r)
}

// evictEnded forgets ended roots and their subagents, stopping their
// finished streams.
func (a *agent) evictEnded() {
	for id, r := range a.roots {
		if !r.ended {
			continue
		}
		for _, c := range r.children {
			stop(c)
		}
		a.children -= len(r.children)
		stop(r)
		delete(a.roots, id)
	}
}

// evictRestored forgets the earliest opted-in root that was restored from
// the hook state and has had no hook since (its Claude most likely exited
// while no observer ran), leaving its stream open.
func (a *agent) evictRestored() {
	for _, id := range a.state.file.Sessions {
		r := a.roots[id]
		if r == nil || !r.restored || r.hooked {
			continue
		}
		for _, c := range r.children {
			stop(c)
		}
		a.children -= len(r.children)
		stop(r)
		delete(a.bySubagents, r.subagents)
		if err := a.watch.drop(r.subagents); err != nil {
			a.reportOnce("Claude session " + r.id + ": " + err.Error())
		}
		delete(a.roots, id)
		a.state.remove(id)
		a.cfg.Report("No longer streaming Claude session " + id + " (opted in before a restart, no hook since): the limit is " + strconv.Itoa(maxRootSessions) + " sessions.")
		return
	}
}

// restore opts in again the root sessions saved in the hook state: their
// streams were not closed when the previous observer stopped, so their
// transcripts are streamed again (resumed from the stream state) and
// watched, before any new hook names them. Those Claude had ended are ended
// again at once: what's left is sent, then session.close.
func (a *agent) restore() error {
	now := time.Now()
	for _, id := range slices.Clone(a.state.file.Sessions) {
		st, err := projectStore(a.cfg.ClaudeHome, a.state.dir(id, a.cfg.Repo))
		if err != nil {
			return err
		}
		name, _, ok := fileOf(st, id)
		if !ok {
			continue
		}
		ended := a.state.isEnded(id)
		r, err := a.register(id, name, st)
		if err != nil {
			return err
		}
		if r == nil {
			continue
		}
		r.restored = true
		a.wake(r, now)
		if ended {
			a.end(r)
			continue
		}
		a.discover(r)
	}
	return nil
}

// notifyActive gives cfg.Active the number of roots that got a hook in this
// run and no SessionEnd since, when it changed.
func (a *agent) notifyActive() {
	if a.cfg.Active == nil {
		return
	}
	n := 0
	for _, r := range a.roots {
		if r.hooked && !r.ended && r.endAt.IsZero() {
			n++
		}
	}
	if n != a.active {
		a.active = n
		a.cfg.Active(n)
	}
}

// child tracks subagent agentID of root r and starts it if its transcript
// exists. It returns nil when the limit is reached (reported).
func (a *agent) child(r *session, agentID string) *session {
	if a.children >= maxSubagentSessions {
		a.reportOnce(fmt.Sprintf("Not streaming more Claude subagents: the limit is %d; restart 'entire live claude'.", maxSubagentSessions))
		return nil
	}
	name, _, err := r.subagents.file(agentID)
	if err != nil {
		return nil
	}
	c := &session{id: childSessionID(r.id, agentID), name: name, store: r.subagents, root: r}
	r.children[agentID] = c
	a.children++
	a.wake(c, time.Now())
	return c
}

// discover tracks the subagent transcripts already in r's subagents
// directory.
func (a *agent) discover(r *session) {
	ids, err := r.subagents.listAgents()
	if err != nil {
		a.reportOnce("Claude session " + r.id + ": cannot list its subagents: " + err.Error())
		return
	}
	now := time.Now()
	for _, id := range ids {
		if c := r.children[id]; c != nil {
			a.wake(c, now)
		} else if a.child(r, id) == nil {
			break
		}
	}
}

// reconcile applies file notifications: a write wakes the session it
// belongs to, a new subagent transcript of an opted-in root starts it.
// Transcripts of sessions no hook opted in are ignored.
func (a *agent) reconcile(changes []storeChange) {
	now := time.Now()
	for _, ch := range changes {
		if ch.store.parent == "" { // a project store
			for _, r := range a.roots {
				if r.store == ch.store && (ch.name == "" || ch.name == r.name) {
					a.wake(r, now)
				}
			}
			continue
		}
		r := a.bySubagents[ch.store]
		if r == nil || r.ended {
			continue
		}
		if ch.name == "" {
			a.discover(r)
			continue
		}
		id := agentIDFromFile(ch.name)
		if id == "" {
			continue
		}
		if c := r.children[id]; c != nil {
			a.wake(c, now)
			continue
		}
		// A removal is no discovery.
		if ok, err := r.subagents.present(ch.name); ok || err != nil {
			a.child(r, id)
		}
	}
}

// wake reacts to a hook or write for s: it starts s if it isn't yet (and its
// transcript exists), and schedules one Changed after changeDelay. A pending
// Changed is not pushed back, so a steady stream of writes is still read.
func (a *agent) wake(s *session, now time.Time) {
	if s.ended {
		return
	}
	if s.sess == nil || s.restart {
		a.start(s)
	}
	if s.sess == nil {
		return
	}
	if s.changeAt.IsZero() {
		s.changeAt = now.Add(changeDelay)
	}
	if !s.endAt.IsZero() {
		s.endAt = now.Add(endQuiet)
		if s.endAt.After(s.endBy) {
			s.endAt = s.endBy
		}
	}
}

// start starts s's stream once its transcript exists. A failure is reported
// once and retried on the session's next hook or write.
func (a *agent) start(s *session) {
	ok, err := s.store.present(s.name)
	if errors.Is(err, errNotRegular) {
		a.reportOnce("Not streaming Claude session " + s.id + ": its transcript is not a regular file (symlinks are refused).")
		return
	}
	if err != nil {
		a.reportOnce("Claude session " + s.id + ": " + err.Error())
		return
	}
	if !ok {
		return // not written yet: its creation wakes it
	}
	st, name := s.store, s.name
	t := sessionsource.Transcript{
		SessionID:  s.id,
		Agent:      AgentName,
		CWD:        a.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewClaudeAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
	}
	if s.root != nil {
		t.ParentSessionID = s.root.id
	} else {
		// Only a root links the subagents it launches (to its child streams).
		t.Subagents = subagentNaming(s.id)
	}
	ctx := a.ctx
	if ctx.Err() != nil {
		ctx = context.WithoutCancel(ctx) // a drained hook, after Run's context ended
	}
	started, err := a.starter.Start(ctx, t)
	if err != nil {
		a.reportOnce("Claude session " + s.id + ": cannot start its stream: " + err.Error())
		return
	}
	if s.sess != nil {
		s.sess.Stop() // the ended stream it replaces is finished
	}
	s.sess, s.restart = started, false
}

func (a *agent) nextDue() time.Time {
	var next time.Time
	earliest := func(t time.Time) {
		if !t.IsZero() && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	for _, r := range a.roots {
		earliest(r.changeAt)
		earliest(r.endAt)
		for _, c := range r.children {
			earliest(c.changeAt)
		}
	}
	return next
}

// fire runs the debounced Changed calls and the settled ends that are due.
func (a *agent) fire(now time.Time) {
	for _, r := range a.roots {
		for _, c := range r.children {
			changed(c, now)
		}
		changed(r, now)
		if !r.endAt.IsZero() && !r.endAt.After(now) {
			a.end(r)
		}
	}
}

func changed(s *session, now time.Time) {
	if s.changeAt.IsZero() || s.changeAt.After(now) {
		return
	}
	s.changeAt = time.Time{}
	if s.sess != nil && !s.ended {
		s.sess.Changed()
	}
}

// awaitClose flushes sess, root id's ended stream, in the background while
// Run's context lasts, and tells the loop once its session.close is acked.
// After the context ends, stopAll's final flush does it.
func (a *agent) awaitClose(id string, sess sessionsource.Session) {
	if a.ctx.Err() != nil {
		return
	}
	go func() {
		if sess.Flush(a.ctx) != nil {
			return
		}
		select {
		case a.closed <- closedSession{id, sess}:
		case <-a.ctx.Done():
		}
	}()
}

// streamClosed forgets root c.id in the hook state once its ended stream's
// session.close is acked, unless Claude resumed it since.
func (a *agent) streamClosed(c closedSession) {
	if r := a.roots[c.id]; r != nil && (!r.ended || r.sess != c.sess) {
		return
	}
	if a.state.isEnded(c.id) {
		a.state.remove(c.id)
	}
}

// end ends root r after its SessionEnd settled, and its subagents whose stop
// was reported. A subagent that never reported its stop is stopped instead:
// its stream stays open, since its end is unknown. The subagents directory
// is no longer watched. r leaves the hook state once its session.close is
// acked; until then a restart ends it again.
func (a *agent) end(r *session) {
	r.endAt, r.endBy, r.changeAt, r.ended = time.Time{}, time.Time{}, time.Time{}, true
	if r.sess == nil {
		a.state.remove(r.id) // nothing was streamed: nothing to close
	} else {
		// It stays in the hook state, marked ended, until its session.close
		// is acked: a restart before that sends what's left and closes it.
		a.state.setEnded(r.id, true)
		r.sess.Ended()
		a.awaitClose(r.id, r.sess)
	}
	for _, c := range r.children {
		c.changeAt = time.Time{}
		if c.ended || c.sess == nil {
			continue
		}
		if c.stopSeen {
			c.sess.Ended()
			c.ended = true
			continue
		}
		c.sess.Stop()
		c.sess, c.restart = nil, false
		a.cfg.Report("Claude subagent " + c.id + " did not report its end; its stream stays open.")
	}
	delete(a.bySubagents, r.subagents)
	if err := a.watch.drop(r.subagents); err != nil {
		a.reportOnce("Claude session " + r.id + ": " + err.Error())
	}
	a.cfg.Report("Claude session " + r.id + " ended")
}

// stopAll runs when ctx ends. Sessions Claude ended (SessionEnd received,
// settled or not) are ended now if they aren't yet and flushed, all at
// once, within cfg.FinalFlush, so their session.close is sent. Then every
// session is stopped; one without a SessionEnd is never ended.
func (a *agent) stopAll() {
	for _, r := range a.roots {
		if !r.endAt.IsZero() {
			a.end(r)
		}
	}
	var flush []*session
	for _, r := range a.roots {
		for _, c := range r.children {
			if c.ended && c.sess != nil {
				flush = append(flush, c)
			}
		}
		if r.ended && r.sess != nil {
			flush = append(flush, r)
		}
	}
	a.flush(flush)
	for _, r := range a.roots {
		for _, c := range r.children {
			stop(c)
		}
		stop(r)
	}
}

// flush flushes sessions concurrently under a fresh context (Run's has
// ended) bounded by cfg.FinalFlush, and returns by then even if a flush
// doesn't.
func (a *agent) flush(sessions []*session) {
	if len(sessions) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.FinalFlush)
	defer cancel()
	type result struct {
		id  string
		err error
	}
	results := make(chan result, len(sessions))
	for _, s := range sessions {
		go func(id string, sess sessionsource.Session) {
			results <- result{id, sess.Flush(ctx)}
		}(s.id, s.sess)
	}
	for range sessions {
		select {
		case r := <-results:
			if r.err != nil {
				a.cfg.Report("Claude session " + r.id + ": its last events were not all sent: " + r.err.Error())
			} else if root := a.roots[r.id]; root != nil && root.ended {
				a.state.remove(r.id) // its session.close is acked
			}
		case <-ctx.Done():
			a.cfg.Report(fmt.Sprintf("Gave up sending the last events of ended Claude sessions after %v; their streams stay open.", a.cfg.FinalFlush))
			return
		}
	}
}

func stop(s *session) {
	if s.sess != nil {
		s.sess.Stop()
		s.sess = nil
	}
}
