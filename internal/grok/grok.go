// Package grok finds a Grok Build session's file (Grok 1's updates.jsonl or
// Grok 2's transcript, see host.go), watches it through native file
// notifications, and says when it changed or ended. It hands the file, with
// the adapter for its format, to sessionsource. It owns only where Grok's
// sessions are and when they change: it knows nothing about the stream
// protocol, event shapes or HTTP, and it never writes to Grok's files or
// settings.
package grok

import (
	"errors"
	"path/filepath"
	"time"
)

// AgentName is session.open's agent name for Grok sessions, the one the
// Entire CLI records in checkpoints.
const AgentName = "Grok Build"

// Config says which checkout and which Grok home the sessions are in.
type Config struct {
	Repo string // the checkout root, absolute
	Home string // $GROK_HOME, else ~/.grok; absolute
	// Launch is the Grok about to be launched (Version), or 0 when none is.
	// Grok 2 writes every session, also one it takes over from Grok 1, as its
	// own; Grok 1 doesn't know Grok 2's.
	Launch int
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

// Session is a Grok session found by Locate or Latest, or the new one Expect
// names: what Follow streams.
type Session struct {
	ID   string
	CWD  string // the folder it ran in, or runs in
	File string // what Follow reads, which a new session doesn't have yet

	place place  // File's folder
	name  string // File's name in it
	grok2 bool   // File is a Grok 2 transcript
}

// Listed is one of the checkout's sessions, as List found it.
type Listed struct {
	ID       string
	Modified time.Time
	Size     int64
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.Home) {
		return errors.New("grok: the Grok home and the checkout must be absolute paths")
	}
	return nil
}
