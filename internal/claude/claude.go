// Package claude finds a Claude Code session's transcript and its
// subagents', follows their changes through trigger, and hands each to
// sessionsource with the CLI's Claude adapter. It knows nothing about the
// stream protocol, event shapes or HTTP, and never writes to Claude's files
// or settings.
package claude

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// AgentName is session.open's agent name for Claude sessions.
const AgentName = "Claude Code"

// Config says which checkout and which Claude home the sessions are in.
type Config struct {
	// Repo is the checkout root, absolute. Sessions that ran in it or in any
	// folder inside it are accepted.
	Repo       string
	ClaudeHome string // Claude's config directory (~/.claude), absolute
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the
	// ended sessions still have, session.close included. Zero means 5 s.
	FinalFlush time.Duration
	// Nudge, when set, rereads the root transcript (and looks for
	// subagents) on each value: the console's headless Claude nudges it on
	// every stdout line, so records go out about one flush after Claude
	// writes them, without waiting for a file notification.
	Nudge <-chan struct{}
}

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

// Session is a Claude session found by Locate or expected by Expect: what
// Follow streams.
type Session struct {
	// ID is Claude's session ID, the stream's session ID.
	ID string
	// Dir is the folder the session ran in: its transcript's cwd (Locate),
	// or the folder it is launched in (Expect).
	Dir string
	// Transcript is the transcript's path, for messages only: it is always
	// opened from the Claude home, never through this path.
	Transcript string

	store *store // the project store holding the transcript
}

const (
	// defaultFinalFlush is Config.FinalFlush's default.
	defaultFinalFlush = 5 * time.Second

	maxSubagentSessions = 256
)

// Follow streams session s and its subagents (each a child stream
// <id>:agent:<agentId>) until ctx ends (streams are stopped and stay open)
// or end is closed (once the transcripts settled, they are all ended and
// flushed within Config.FinalFlush). A stream starts once its transcript
// exists. A nil end never closes. It returns an error only when the file
// watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.store == nil {
		return errors.New("claude: Follow needs a session from Locate or Expect")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	if s.store.prefix != "" {
		found, err := awaitStore(ctx, cfg, &s, end)
		if err != nil || !found {
			return err
		}
	}
	subagents, err := s.store.subagents(s.ID)
	if err != nil {
		return err
	}
	name, _, err := s.store.file(s.ID)
	if err != nil {
		return err
	}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("claude: %w", err)
	}
	defer func() { _ = watch.Close() }()
	// Subscribed before anything is read; other sessions' transcripts make
	// no Events.
	storeFolder, subagentFolder := s.store.folder(), subagents.folder()
	if err := watch.Watch(storeFolder, func(n string) bool { return n == name }); err != nil {
		return fmt.Errorf("claude: watch the project store: %w", err)
	}
	if err := watch.Watch(subagentFolder, func(n string) bool { return agentIDFromFile(n) != "" }); err != nil {
		return fmt.Errorf("claude: watch the subagents folder: %w", err)
	}
	f := &follower{
		ctx: ctx, cfg: cfg, starter: sessions,
		root:      &tracked{id: s.ID, name: name, store: s.store},
		edits:     editNaming(cfg.Repo, s.Dir),
		subagents: subagents, children: map[string]*tracked{}, reported: map[string]bool{},
	}
	defer f.stopAll()
	f.wake(f.root)
	if f.root.sess == nil {
		f.cfg.Report("Waiting for Claude session " + s.ID + "'s transcript " + s.Transcript)
	}
	f.discover()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end = nil
			f.wake(f.root)
			watch.Settle()
		case ev := <-watch.Events():
			switch ev.Folder {
			case nil:
				f.cfg.Report("File notifications overflowed; rechecking the observed Claude transcripts.")
				f.wake(f.root)
				f.discover()
			case storeFolder:
				f.wake(f.root)
			case subagentFolder:
				f.subagentChanged(ev.Name)
			}
		case <-cfg.Nudge:
			f.wake(f.root)
			f.discover()
		case <-watch.Settled():
			f.finish()
			return nil
		case err := <-watch.Errors():
			return fmt.Errorf("claude: %w", err)
		}
	}
}

// awaitStore waits for the project store of s known only by its prefix (a
// long store name) to hold s's transcript, watching the projects folder and
// every store with that prefix, and sets s to it. found is false when ctx
// ends or end is closed first (reported).
func awaitStore(ctx context.Context, cfg Config, s *Session, end <-chan struct{}) (found bool, err error) {
	name, _, err := s.store.file(s.ID)
	if err != nil {
		return false, err
	}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return false, fmt.Errorf("claude: %w", err)
	}
	defer func() { _ = watch.Close() }()
	if err := watch.Watch(newStore(s.store.home, "projects").folder(), nil); err != nil {
		return false, fmt.Errorf("claude: watch the projects folder: %w", err)
	}
	cfg.Report("Waiting for Claude session " + s.ID + "'s transcript " + s.Transcript)
	watched := map[string]bool{}
	resolve := func() bool {
		st, candidates, err := s.store.findLong(name)
		if st != nil {
			s.store, s.Transcript = st, filepath.Join(st.dir, name)
			return true
		}
		if err != nil {
			return false // the projects directory doesn't exist yet: watched
		}
		for _, c := range candidates {
			if !watched[c.dir] {
				watched[c.dir] = true
				if err := watch.Watch(c.folder(), func(n string) bool { return n == name }); err != nil {
					cfg.Report("Claude session " + s.ID + ": cannot watch " + c.dir + ": " + err.Error())
				}
			}
		}
		return false
	}
	for {
		if resolve() {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, nil
		case <-end:
			if resolve() {
				return true, nil
			}
			cfg.Report("Claude session " + s.ID + " wrote no transcript; nothing was streamed.")
			return false, nil
		case <-watch.Events():
		case err := <-watch.Errors():
			return false, fmt.Errorf("claude: %w", err)
		}
	}
}

// tracked is the root session's transcript or a subagent's.
type tracked struct {
	id    string
	name  string // transcript file name in store
	store *store
	child bool // a subagent of the root

	sess sessionsource.Session
}

type follower struct {
	ctx       context.Context // Follow's: bounds every Start
	cfg       Config
	starter   Starter
	root      *tracked
	subagents *store
	children  map[string]*tracked // by agent ID
	reported  map[string]bool
	// edits is the edit hook of the root and its subagents: they run in
	// the session's folder.
	edits *sessionsource.EditNaming
}

// reportOnce reports msg the first time it is seen (bounded).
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

// child tracks subagent agentID; nil past the limit or for an invalid ID.
func (f *follower) child(agentID string) *tracked {
	if len(f.children) >= maxSubagentSessions {
		f.reportOnce(fmt.Sprintf("Not streaming more Claude subagents of session %s: the limit is %d.", f.root.id, maxSubagentSessions))
		return nil
	}
	name, _, err := f.subagents.file(agentID)
	if err != nil {
		return nil
	}
	c := &tracked{id: childSessionID(f.root.id, agentID), name: name, store: f.subagents, child: true}
	f.children[agentID] = c
	f.wake(c)
	return c
}

// discover tracks the subagent transcripts already in the subagents folder.
func (f *follower) discover() {
	ids, err := f.subagents.listAgents()
	if err != nil {
		f.reportOnce("Claude session " + f.root.id + ": cannot list its subagents: " + err.Error())
		return
	}
	for _, id := range ids {
		if c := f.children[id]; c != nil {
			f.wake(c)
		} else if f.child(id) == nil {
			break
		}
	}
}

// subagentChanged applies a change of file name in the subagents folder,
// or of the whole folder ("").
func (f *follower) subagentChanged(name string) {
	if name == "" {
		f.discover()
		return
	}
	id := agentIDFromFile(name)
	if id == "" {
		return
	}
	if c := f.children[id]; c != nil {
		f.wake(c)
		return
	}
	// A removal is no discovery.
	if ok, err := f.subagents.present(name); ok || err != nil {
		f.child(id)
	}
}

// wake starts t if it isn't yet, and says it changed.
func (f *follower) wake(t *tracked) {
	if t.sess == nil {
		f.start(t)
	}
	if t.sess != nil {
		t.sess.Changed()
	}
}

// start starts t's stream once its transcript exists; a failure is
// reported once and retried on the next change.
func (f *follower) start(t *tracked) {
	ok, err := t.store.present(t.name)
	if errors.Is(err, errNotRegular) {
		f.reportOnce("Not streaming Claude session " + t.id + ": its transcript is not a regular file (symlinks are refused).")
		return
	}
	if err != nil {
		f.reportOnce("Claude session " + t.id + ": " + err.Error())
		return
	}
	if !ok {
		return
	}
	st, name := t.store, t.name
	tr := sessionsource.Transcript{
		SessionID:  t.id,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewClaudeAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
		Edits:      f.edits,
	}
	if t.child {
		tr.ParentSessionID = f.root.id
	} else {
		tr.Subagents = subagentNaming(t.id)
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.reportOnce("Claude session " + t.id + ": cannot start its stream: " + err.Error())
		return
	}
	t.sess = started
	if !t.child {
		f.cfg.Report("Streaming Claude session " + t.id)
	}
}

// finish ends the root and its subagents together (a subagent's own end
// is never seen) and flushes them.
func (f *follower) finish() {
	var ended []sessionsource.Named
	for _, c := range f.children {
		if c.sess != nil {
			ended = append(ended, sessionsource.Named{Name: "Claude session " + c.id, Session: c.sess})
		}
	}
	if f.root.sess == nil {
		f.cfg.Report("Claude session " + f.root.id + " wrote no transcript; nothing was streamed.")
	} else {
		ended = append(ended, sessionsource.Named{Name: "Claude session " + f.root.id, Session: f.root.sess})
	}
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, "Claude session "+f.root.id, ended)
	f.cfg.Report("Claude session " + f.root.id + " ended")
}

func (f *follower) stopAll() {
	for _, c := range f.children {
		stop(c)
	}
	stop(f.root)
}

func stop(t *tracked) {
	if t.sess != nil {
		t.sess.Stop()
		t.sess = nil
	}
}

// projectsDir holds one project store per launch directory.
func projectsDir(home string) string { return filepath.Join(home, "projects") }
