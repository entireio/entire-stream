package streamobserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/fsnotify/fsnotify"
)

const maxLineBytes = 4 << 20

// Config deliberately has no agent-control or credential fields. Ready prints
// an ephemeral opt-in endpoint. Report receives operational metadata, not content.
type Config struct {
	Repo         string
	ClaudeHome   string
	PiHome       string // Pi's agent directory (~/.pi/agent); "" = don't observe Pi
	PiSessionDir string // Pi's custom session directory, if configured (flat)
	Server       string
	Ready        func(string)
	Report       func(string)
}

type watched struct {
	id          string
	name        string
	store       *sessionStore
	decode      func([]byte) ([]object, error)
	offset      int64
	fileInfo    os.FileInfo
	replayUntil int64
	replaying   bool
	pendingEnd  string
	endOwesTurn bool // the pending SessionEnd also ends a turn (open, or its TurnEnd replaced)
	endAfter    time.Time
	failed      bool
	ended       bool
	turnEnded   bool                        // no file update was sent since the last turn end
	beforeEnd   func(context.Context) error // runs before the turn end is sent (Pi parent: end its subagents)
	nextRead    time.Time
	retryUntil  time.Time
	skipping    bool                        // discarding the rest of a record over maxLineBytes
	skip        func(context.Context) error // reports a skipped record

	pi             *piDecoder      // Pi sessions only
	parent         string          // Pi subagent: the parent's session id
	fileless       bool            // Pi subagent started with --no-session: content arrives as Message events
	linked         bool            // subagent_spawned sent on the parent
	callID         string          // the parent's tool call that started it ("" = unknown)
	seq            int             // last Message number received
	endSeen        bool            // the subagent reported its end (SessionEnd)
	turnOpen       bool            // Pi only: a turn started and no turn end was received or sent since
	incomplete     map[string]bool // reasons already reported
	children       []*watched      // Pi parent: its file-less subagents still open
	forgotReported bool
}

// Run serves hook discovery and native filesystem notifications until cancelled
// or delivery fails. Idle sessions have no recurring timers or filesystem I/O.
// Claude and its checkpoint hooks continue independently of this observer.
func Run(ctx context.Context, cfg Config) error {
	if err := validateLocalURL(cfg.Server); err != nil {
		return err
	}
	store, err := claudeStore(cfg.ClaudeHome, cfg.Repo)
	if err != nil {
		return fmt.Errorf("open Claude session store: %w", err)
	}
	watch, err := newDirectoryWatch(store)
	if err != nil {
		return err
	}
	defer watch.watcher.Close()
	client, err := localClient(5 * time.Second)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	out := &sink{url: cfg.Server, client: client, report: cfg.Report}
	o := &observer{cfg: cfg, out: out, stores: map[string]*sessionStore{agentClaude: store}, sessions: map[string]*watched{}}
	defer func() {
		if ctx.Err() != nil { // stopped (Ctrl-C), not failed
			o.closeOpen()
		}
	}()
	var piWatch *directoryWatch
	if cfg.PiHome != "" {
		// Pi is optional: a Pi store that can't be watched at startup (a
		// symlinked session folder) must not stop observing Claude.
		pi, err := piStore(cfg.PiHome, cfg.PiSessionDir, cfg.Repo)
		if err == nil {
			piWatch, err = newDirectoryWatch(pi)
		}
		if err != nil {
			cfg.Report("Pi not observed: " + err.Error())
		} else {
			defer piWatch.watcher.Close()
			o.stores[agentPi] = pi
		}
	}
	if err := out.post(ctx, "", object{fieldJSONRPC: rpcVersion, "id": 1, fieldMethod: "initialize", fieldParams: object{
		"protocolVersion": 1, "clientInfo": object{fieldName: "entire-stream-observer", "version": "0"}, "clientCapabilities": object{},
	}}); err != nil {
		return serverDown(cfg.Server, err)
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listen for stream hooks: %w", err)
	}
	defer listener.Close()
	tokenBytes := make([]byte, 32)
	if _, err := rand.Read(tokenBytes); err != nil {
		return fmt.Errorf("generate hook token: %w", err)
	}
	token := hex.EncodeToString(tokenBytes)
	hooks := make(chan Event, 128)
	previews := newPreviewBox()
	refused := make(chan struct{}, 1)
	server := &http.Server{Handler: hookHandler(token, cfg.Repo, out.liveList, hooks, previews, refused), ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, IdleTimeout: time.Second, MaxHeaderBytes: 8 << 10}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	defer server.Close()
	if out.liveList != "" {
		// TEMPORARY (forward_status.go): where sessions will appear.
		cfg.Report("Watch live: " + out.liveList)
	}
	cfg.Ready("http://" + listener.Addr().String() + "/hook#" + token)
	onHook := func(e Event) error {
		// Hooks also reconcile a directory created before its notification arrived.
		changed, err := watch.refresh()
		if err != nil {
			return err
		}
		if piWatch != nil {
			piChanged, err := piWatch.refresh()
			if err != nil {
				return err
			}
			changed = changed || piChanged
		}
		if changed {
			wakeSessions(o.sessions, "", true, time.Now())
		}
		return o.handle(ctx, e)
	}
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		// A nil channel disables this select arm completely when all sessions idle.
		var due <-chan time.Time
		if next := nextReadTime(o.sessions); !next.IsZero() {
			timer.Reset(time.Until(next))
			due = timer.C
		} else {
			timer.Stop()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("stream stopped: %w", ctx.Err())
		case err := <-served:
			return fmt.Errorf("hook receiver stopped: %w", err)
		case e := <-hooks:
			if err := onHook(e); err != nil {
				return err
			}
		case <-refused:
			cfg.Report(refusedReport)
			refused = nil // reported once
		case event, ok := <-watch.watcher.Events:
			if !ok {
				return errors.New("filesystem watcher event channel closed; restart observer")
			}
			name, all, err := watch.changed(event)
			if err != nil {
				return err
			}
			wakeSessions(o.sessions, name, all, time.Now())
		case err, ok := <-watch.watcher.Errors:
			if !ok {
				return errors.New("filesystem watcher error channel closed; restart observer")
			}
			if err := watch.recover(err, o.sessions, cfg.Report); err != nil {
				return err
			}
		case event, ok := <-piWatch.events():
			if !ok {
				return errors.New("filesystem watcher event channel closed; restart observer")
			}
			name, all, err := piWatch.changed(event)
			if err != nil {
				return err
			}
			wakeSessions(o.sessions, name, all, time.Now())
		case err, ok := <-piWatch.errors():
			if !ok {
				return errors.New("filesystem watcher error channel closed; restart observer")
			}
			if err := piWatch.recover(err, o.sessions, cfg.Report); err != nil {
				return err
			}
		case <-previews.ready:
			// Events received before these previews come first (a new
			// session's first prompt before its answer's preview).
			for n := len(hooks); n > 0; n-- {
				if err := onHook(<-hooks); err != nil {
					return err
				}
			}
			for _, e := range previews.take() {
				if err := o.preview(ctx, e); err != nil {
					return err
				}
			}
		case <-due:
			now := time.Now()
			// Only this loop reads/forwards transcripts: at most one reader per session
			// (and globally), with no goroutines racing on offsets or turn boundaries.
			for _, w := range o.sessions {
				if w.ended || w.nextRead.IsZero() || w.nextRead.After(now) {
					continue
				}
				result, err := w.readChanges(ctx, o.out)
				if err != nil {
					return fmt.Errorf("observe session %s: %w", w.id, err)
				}
				w.afterRead(time.Now(), result)
			}
		}
	}
}

// serverDown explains a failed first contact with the ACP debug server: say
// what to start, on the address the observer was given.
func serverDown(server string, err error) error {
	addr := "127.0.0.1:8787"
	if u, perr := url.Parse(server); perr == nil && u.Host != "" {
		addr = u.Host
	}
	return fmt.Errorf("no ACP debug server at %s (%w). Start it first: acp-debug-server --addr %s (add the --forward-* flags to also show sessions in entire.io), or point --server / ENTIRE_STREAM_SERVER at a running one", server, err, addr)
}

// closeOnStopTimeout bounds closing the open sessions when the observer stops.
const closeOnStopTimeout = 2 * time.Second

type observer struct {
	cfg      Config
	out      *sink
	stores   map[string]*sessionStore // by agent; nil when not configured
	sessions map[string]*watched      // by sessionKey
	gone     []string                 // recently ended file-less subagents (sessionKey): their late events are dropped
	noFile   []string                 // Pi sessions reported as having no session file (bounded)
}

// handle applies one receiver event: the first event of an unknown session
// registers it; lifecycle kinds then drive the turn and session ends.
func (o *observer) handle(ctx context.Context, e Event) error {
	w := o.sessions[sessionKey(e.Agent, e.SessionID)]
	if w == nil {
		if slices.Contains(o.gone, sessionKey(e.Agent, e.SessionID)) {
			return nil
		}
		var err error
		switch agentOf(e.Agent) {
		case agentPi:
			w, err = o.registerPi(ctx, e)
		default:
			w, err = o.registerClaude(ctx, e)
		}
		if err != nil || w == nil {
			return err
		}
	}
	switch {
	case e.Kind == eventBranch:
		return o.branch(ctx, w, e)
	case e.Kind == eventMessage:
		return o.childMessage(ctx, w, e)
	case w.fileless:
		return o.filelessLifecycle(ctx, w, e)
	}
	if w.ended && e.Kind != eventSessionStart {
		return nil // a closed session's late or repeated event (a retried SessionEnd)
	}
	if e.Kind == eventSessionStart {
		// The same session started again (Pi /reload, a resume): reopen it if
		// closed, and cancel a session end still in its quiet window. A turn
		// that end owed still gets its turn end.
		if w.ended {
			if err := o.reopen(ctx, w); err != nil {
				return err
			}
		}
		if w.pendingEnd == eventSessionEnd {
			w.pendingEnd = ""
			if w.endOwesTurn && !w.turnEnded {
				w.pendingEnd = eventTurnEnd
			}
		}
	}
	if w.pi != nil && e.Kind == eventSessionEnd && e.Failed {
		// Pi's SessionEnd failed means the extension couldn't send all its
		// events in time, not that the turn failed.
		if err := o.incomplete(ctx, w, "the extension could not send all its events"); err != nil {
			return err
		}
		e.Failed = false
	}
	if e.Kind == eventTurnStart && w.pendingEnd != "" {
		// Don't carry a pending previous end into a new prompt's quiet window.
		w.endAfter = time.Time{}
		if _, err := w.readChanges(ctx, o.out); err != nil {
			return err
		}
	}
	if e.Kind == eventTurnStart {
		w.turnEnded = false // after the previous turn's end was sent above
	}
	if w.pi != nil {
		switch e.Kind {
		case eventTurnStart:
			// After the previous turn's rest was read: this turn's stop
			// reason comes from its own answers.
			w.turnOpen, w.pi.lastStop = true, ""
			if err := o.firstPrompt(ctx, w, e.Prompt); err != nil {
				return err
			}
		case eventTurnEnd:
			w.turnOpen = false
		}
	}
	if e.Kind == eventTurnEnd || e.Kind == eventSessionEnd {
		// A session end right after a failed turn's end (pi -p) keeps it failed.
		w.failed = e.Failed || (w.pendingEnd != "" && w.failed)
		if e.Kind == eventSessionEnd {
			w.endOwesTurn = w.turnOpen || w.pendingEnd == eventTurnEnd
		}
		w.pendingEnd = e.Kind
		w.endAfter = time.Now().Add(endQuietWindow)
	}
	if w.pi != nil && w.parent != "" && e.Kind == eventSessionEnd && !w.endSeen {
		// A subagent with its own file: read it to the end for its last
		// stopReason, report its state; finish() closes it.
		w.endSeen = true
		if err := o.drain(ctx, w); err != nil {
			return err
		}
		if err := o.childState(ctx, w, childEndState(w, e.Failed)); err != nil {
			return err
		}
	}
	w.wake(time.Now())
	return nil
}

// claudeSession is the session's file name when the hook's transcript is that file.
func claudeSession(store *sessionStore, e Event) (string, bool) {
	name, expected, err := store.SessionFile(e.SessionID)
	return name, err == nil && filepath.Clean(expected) == filepath.Clean(e.Transcript)
}

func (o *observer) registerClaude(ctx context.Context, e Event) (*watched, error) {
	store := o.stores[agentClaude]
	name, ok := claudeSession(store, e)
	if !ok {
		o.cfg.Report("Ignored hook: transcript does not match this checkout's Claude session store.")
		return nil, nil //nolint:nilnil // nil watched: hook ignored (reported)
	}
	var model string
	decode := func(line []byte) ([]object, error) {
		updates, err := decodeLine(line)
		if m := lineModel(line); err == nil && m != "" && m != model {
			model = m
			updates = append([]object{modelInfo(m)}, updates...)
		}
		return updates, err
	}
	return o.watch(ctx, e, store, name, decode, "Claude Code (hooks)")
}

// watch starts observing a session: name is its file in store ("" for a Pi
// subagent with no file). It announces the session before any content.
func (o *observer) watch(ctx context.Context, e Event, store *sessionStore, name string, decode func([]byte) ([]object, error), agentName string) (*watched, error) {
	if len(o.sessions) >= maxSessions {
		o.evictEnded()
	}
	if len(o.sessions) >= maxSessions {
		return nil, errors.New("observer session limit reached (64); restart entire stream")
	}
	w := &watched{id: e.SessionID, name: name, store: store, decode: decode}
	w.skip = func(context.Context) error {
		o.cfg.Report(store.label + " session " + w.id + ": skipped a transcript record over 4 MiB.")
		return nil
	}
	// Subscribe BEFORE taking the initial snapshot; concurrent writes leave
	// notifications queued while we announce this session or send its history.
	if name != "" {
		if info, err := store.Lstat(name); err == nil {
			w.fileInfo = info
			w.replayUntil = info.Size()
			w.replaying = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect discovered transcript: %w", err)
		}
	}
	o.sessions[sessionKey(e.Agent, e.SessionID)] = w
	if err := o.out.update(ctx, w.id, infoEvent("observer", object{"readOnly": true})); err != nil {
		return nil, err
	}
	if err := o.out.update(ctx, w.id, infoEvent("agent", object{
		"initialize": object{"agentInfo": object{fieldName: agentName}}, "sessionParams": object{"cwd": o.cfg.Repo},
	})); err != nil {
		return nil, err
	}
	if w.replaying {
		if err := o.out.update(ctx, w.id, infoEvent("replay", object{fieldState: "start", "method": "transcript"})); err != nil {
			return nil, err
		}
	}
	o.cfg.Report("Observing " + store.label + " session " + e.SessionID)
	return w, nil
}

// closeOpen closes the sessions still open when the observer stops, so
// viewers see them end instead of live with nothing more coming. It first
// reads what their transcripts still hold (the last reply of an agent that
// just exited). It takes at most closeOnStopTimeout in all; a session it
// can't close stays open on the server.
func (o *observer) closeOpen() {
	ctx, cancel := context.WithTimeout(context.Background(), closeOnStopTimeout)
	defer cancel()
	for _, w := range o.sessions {
		for !w.ended && w.name != "" {
			result, err := w.readChanges(ctx, o.out)
			if err != nil {
				o.cfg.Report("Could not read session " + w.id + " on stop: " + err.Error())
				break
			}
			if !result.advanced {
				break
			}
		}
		if w.ended {
			continue
		}
		if err := o.out.close(ctx, w.id); err != nil {
			o.cfg.Report("Could not close session " + w.id + " on stop: " + err.Error())
			return
		}
		w.ended = true
	}
}

// reopen announces a closed session again when its agent starts it again
// (Pi /reload, a resume): the server then takes it as live, not closed.
// It goes on from where it was read: nothing is replayed.
func (o *observer) reopen(ctx context.Context, w *watched) error {
	w.ended = false
	if err := o.out.update(ctx, w.id, infoEvent("observer", object{"readOnly": true})); err != nil {
		return err
	}
	o.cfg.Report("Observing " + w.store.label + " session " + w.id + " again")
	return nil
}

// maxSessions bounds the sessions observed at once (AGENTS.md: bounded memory).
const maxSessions = 64

// evictEnded frees the slots of closed sessions. A later event for one
// registers it again: its file is replayed from the start, and the server
// keeps that replay out of a session it already has (replayDup).
func (o *observer) evictEnded() {
	for key, w := range o.sessions {
		if w.ended {
			delete(o.sessions, key)
		}
	}
}

func (w *directoryWatch) recover(err error, sessions map[string]*watched, report func(string)) error {
	if !errors.Is(err, fsnotify.ErrEventOverflow) {
		return fmt.Errorf("filesystem watcher failed (no polling fallback): %w", err)
	}
	report("Filesystem event queue overflow; rescanning observed transcripts from their saved offsets.")
	if _, err := w.refresh(); err != nil {
		return err
	}
	wakeSessions(sessions, "", true, time.Now())
	return nil
}
