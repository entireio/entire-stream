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
	id            string
	name          string
	store         *sessionStore
	offset        int64
	fileInfo      os.FileInfo
	replayUntil   int64
	replaying     bool
	pendingEnd    string
	endAfter      time.Time
	failed        bool
	ended         bool
	nextRead      time.Time
	retryUntil    time.Time
	parent        string
	agentType     string
	childFinished bool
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
	server := &http.Server{Handler: hookHandler(token, cfg.Repo, hooks), ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, IdleTimeout: time.Second, MaxHeaderBytes: 8 << 10}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	defer server.Close()
	cfg.Ready("http://" + listener.Addr().String() + "/hook#" + token)
	sessions := make(map[string]*watched)
	state := &observerState{store: store, watch: watch, out: out, cfg: cfg, sessions: sessions, children: make(map[string]*sessionStore)}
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
			if err := state.hook(ctx, e); err != nil {
				return err
			}
		case event, ok := <-watch.watcher.Events:
			if !ok {
				return errors.New("filesystem watcher event channel closed; restart observer")
			}
			changes, err := watch.changed(event)
			if err != nil {
				return err
			}
			if err := state.reconcile(ctx, changes); err != nil {
				return err
			}
		case err, ok := <-watch.watcher.Errors:
			if !ok {
				return errors.New("filesystem watcher error channel closed; restart observer")
			}
			if err := watch.recover(err, sessions, cfg.Report); err != nil {
				return err
			}
			if err := state.reconcile(ctx, watch.allChanges()); err != nil {
				return err
			}
		case <-due:
			now := time.Now()
			// One loop owns all offsets and forwarding, including child transcripts.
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
