package streamobserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
)

const maxLineBytes = 4 << 20

// Config deliberately has no agent-control or credential fields. Ready prints
// an ephemeral opt-in endpoint. Report receives operational metadata, not content.
type Config struct {
	Repo       string
	ClaudeHome string
	Server     string
	Ready      func(string)
	Report     func(string)
}

type watched struct {
	id          string
	name        string
	store       *sessionStore
	offset      int64
	fileInfo    os.FileInfo
	replayUntil int64
	replaying   bool
	pendingEnd  string
	endAfter    time.Time
	failed      bool
	ended       bool
	turnEnded   bool // no file update was sent since the last turn end
	nextRead    time.Time
	retryUntil  time.Time
	skipping    bool                        // discarding the rest of a record over maxLineBytes
	skip        func(context.Context) error // reports a skipped record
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
	out := &sink{url: cfg.Server, client: client}
	if err := out.post(ctx, "", object{fieldJSONRPC: rpcVersion, "id": 1, fieldMethod: "initialize", fieldParams: object{
		"protocolVersion": 1, "clientInfo": object{"name": "entire-stream-observer", "version": "0"}, "clientCapabilities": object{},
	}}); err != nil {
		return err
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
	refused := make(chan struct{}, 1)
	server := &http.Server{Handler: hookHandler(token, cfg.Repo, hooks, refused), ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, IdleTimeout: time.Second, MaxHeaderBytes: 8 << 10}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	defer server.Close()
	cfg.Ready("http://" + listener.Addr().String() + "/hook#" + token)
	sessions := make(map[string]*watched)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		// A nil channel disables this select arm completely when all sessions idle.
		var due <-chan time.Time
		if next := nextReadTime(sessions); !next.IsZero() {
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
			// Hooks also reconcile a directory created before its notification arrived.
			changed, err := watch.refresh()
			if err != nil {
				return err
			}
			if changed {
				wakeSessions(sessions, "", true, time.Now())
			}
			w := sessions[e.SessionID]
			if w == nil {
				name, expected, err := store.SessionFile(e.SessionID)
				if err != nil || filepath.Clean(expected) != filepath.Clean(e.Transcript) {
					cfg.Report("Ignored hook: transcript does not match this checkout's Claude session store.")
					continue
				}
				if len(sessions) >= maxSessions {
					evictEnded(sessions)
				}
				if len(sessions) >= maxSessions {
					return errors.New("observer session limit reached (64); restart entire stream")
				}
				w = &watched{id: e.SessionID, name: name, store: store, replaying: true}
				w.skip = func(context.Context) error {
					cfg.Report("Claude session " + w.id + ": skipped a transcript record over 4 MiB.")
					return nil
				}
				// Subscribe BEFORE taking the initial snapshot; concurrent writes leave
				// notifications queued while we announce this session or send its history.
				if info, err := store.Lstat(name); err == nil {
					w.fileInfo = info
					w.replayUntil = info.Size()
				} else if !errors.Is(err, os.ErrNotExist) {
					return fmt.Errorf("inspect discovered transcript: %w", err)
				}
				sessions[e.SessionID] = w
				if err := out.update(ctx, w.id, infoEvent("observer", object{"readOnly": true})); err != nil {
					return err
				}
				if err := out.update(ctx, w.id, infoEvent("agent", object{
					"initialize": object{"agentInfo": object{"name": "Claude Code (hooks)"}}, "sessionParams": object{"cwd": cfg.Repo},
				})); err != nil {
					return err
				}
				if err := out.update(ctx, w.id, infoEvent("replay", object{"state": "start", "method": "transcript"})); err != nil {
					return err
				}
				cfg.Report("Observing Claude session " + e.SessionID)
			} else if w.ended {
				if e.Kind != eventSessionStart {
					continue // a closed session's late or repeated event (a retried SessionEnd)
				}
				// The same session started again (a resume): announce it again so
				// the server takes it as live, not closed. Nothing is replayed.
				w.ended = false
				if err := out.update(ctx, w.id, infoEvent("observer", object{"readOnly": true})); err != nil {
					return err
				}
				cfg.Report("Observing Claude session " + w.id + " again")
			}
			if e.Kind == eventTurnStart && w.pendingEnd != "" {
				// Don't carry a pending previous end into a new prompt's quiet window.
				w.endAfter = time.Time{}
				if _, err := w.readChanges(ctx, out); err != nil {
					return err
				}
			}
			if e.Kind == eventTurnStart {
				w.turnEnded = false // after the previous turn's end was sent above
			}
			if e.Kind == eventTurnEnd || e.Kind == eventSessionEnd {
				// A session end right after a failed turn's end keeps it failed.
				w.failed = e.Failed || (w.pendingEnd != "" && w.failed)
				w.pendingEnd = e.Kind
				w.endAfter = time.Now().Add(endQuietWindow)
			}
			w.wake(time.Now())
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
			wakeSessions(sessions, name, all, time.Now())
		case err, ok := <-watch.watcher.Errors:
			if !ok {
				return errors.New("filesystem watcher error channel closed; restart observer")
			}
			if err := watch.recover(err, sessions, cfg.Report); err != nil {
				return err
			}
		case <-due:
			now := time.Now()
			// Only this loop reads/forwards transcripts: at most one reader per session
			// (and globally), with no goroutines racing on offsets or turn boundaries.
			for _, w := range sessions {
				if w.ended || w.nextRead.IsZero() || w.nextRead.After(now) {
					continue
				}
				result, err := w.readChanges(ctx, out)
				if err != nil {
					return fmt.Errorf("observe session %s: %w", w.id, err)
				}
				w.afterRead(time.Now(), result)
			}
		}
	}
}

// maxSessions bounds the sessions observed at once (AGENTS.md: bounded memory).
const maxSessions = 64

// evictEnded frees the slots of closed sessions. A later event for one
// registers it again: its file is replayed from the start, and the server
// keeps that replay out of a session it already has (replayDup).
func evictEnded(sessions map[string]*watched) {
	for id, w := range sessions {
		if w.ended {
			delete(sessions, id)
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
