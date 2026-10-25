// Package codex follows a Codex session through Codex's app-server daemon:
// it finds the session's thread, subscribes to it, and writes what the
// daemon sends to the thread's log, the transcript it hands to
// sessionsource. It only observes: it never answers the daemon's requests
// to clients (approvals belong to the user's Codex) and never writes to
// Codex's files or settings.
package codex

import "errors"

var (
	// ErrNoCodex: the codex binary isn't on PATH.
	ErrNoCodex = errors.New("codex isn't installed (not found on PATH)")
	// ErrDaemonNotRunning: Codex's app-server daemon isn't running, and the
	// caller didn't ask to start it.
	ErrDaemonNotRunning = errors.New("the Codex app-server daemon isn't running")
	// ErrInvalidID: a thread ID that isn't a UUID.
	ErrInvalidID = errors.New("not a Codex thread ID (a UUID)")
)
