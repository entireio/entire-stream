// Package codex follows a Codex session through Codex's app-server daemon:
// it finds the session's thread, subscribes to it, and writes what the
// daemon sends to the thread's log, the transcript it hands to
// sessionsource. It only observes: it never answers the daemon's requests
// to clients (approvals belong to the user's Codex) and never writes to
// Codex's files or settings.
package codex

import (
	"errors"
	"path/filepath"
	"time"
)

// AgentName is session.open's agent name for Codex sessions.
const AgentName = "Codex"

// The stream formats' tags (sessionsource.Transcript.FormatTag) of a
// session's two sources: the daemon log `entire stream codex` writes, and
// the saved rollout an attach follows. Their event sequences differ, so
// switching sources starts a new stream.
const formatDaemon = "codex-daemon"

// defaultCodexBin is the codex binary when Config.CodexBin is empty.
const defaultCodexBin = "codex"

// Config says which checkout the sessions are in and which codex to ask
// for the daemon.
type Config struct {
	Repo string // the checkout root, absolute
	// CodexHome is Codex's home ($CODEX_HOME, else ~/.codex), absolute:
	// LocateRollout finds saved sessions in its sessions folder.
	CodexHome string
	// CodexBin is the codex binary (a name on PATH or a path) used to find
	// or start the daemon; "" means codex.
	CodexBin string
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

func (cfg Config) bin() string {
	if cfg.CodexBin == "" {
		return defaultCodexBin
	}
	return cfg.CodexBin
}

func (cfg Config) report(s string) {
	if cfg.Report != nil {
		cfg.Report(s)
	}
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) {
		return errors.New("codex: the checkout must be an absolute path")
	}
	return nil
}

// Session is a Codex thread found by Locate or expected by Expect: what
// Follow streams.
type Session struct {
	// ID is the thread ID; "" for a new session until it is discovered.
	ID string
	// Dir is the folder Codex runs in (its -C).
	Dir string
	// CWD is the thread's cwd, when known.
	CWD string
	// Model is the thread's model, when known (the thread's, or the
	// subscribe response's).
	Model string

	socket     string          // the daemon's socket; Follow dials it again if conn is nil
	conn       *conn           // Expect's connection, queueing notifications from before launch
	snapshot   map[string]bool // threads loaded before launch
	launchedAt time.Time       // Expect's time: a new thread is created at or after it
}

// Close closes the session's pending connection, if it has one (Follow
// takes it over; a session that is never followed must be closed).
func (s Session) Close() {
	if s.conn != nil {
		s.conn.close()
	}
}

// Listed is one of the checkout's threads, as List or Latest found it.
type Listed struct {
	ID      string
	Dir     string // the thread's cwd
	Updated time.Time
	Name    string
}

var (
	// ErrNoCodex: the codex binary isn't on PATH.
	ErrNoCodex = errors.New("codex isn't installed (not found on PATH)")
	// ErrDaemonNotRunning: Codex's app-server daemon isn't running, and the
	// caller didn't ask to start it.
	ErrDaemonNotRunning = errors.New("the Codex app-server daemon isn't running")
	// ErrInvalidID: a thread ID that isn't a UUID.
	ErrInvalidID = errors.New("not a Codex thread ID (a UUID)")
	// ErrUnknownSession: the daemon has no such thread (or, for Latest, the
	// folder has none).
	ErrUnknownSession = errors.New("no such Codex session")
	// ErrOutsideCheckout: the thread ran, or Codex is launched, outside the
	// checkout.
	ErrOutsideCheckout = errors.New("the Codex session is not in this checkout")
	// ErrNotLoaded: the thread isn't loaded on the daemon (no Codex UI has
	// it open there).
	ErrNotLoaded = errors.New("the Codex session isn't running on Codex's daemon: resume it in Codex first")
	// ErrAmbiguous: two new threads in the launch folder appeared together;
	// neither is followed.
	ErrAmbiguous = errors.New("two new Codex sessions started in this folder at once")
)
