// Package droid is what is specific to Factory AI Droid: where its session
// files are and how they are named, its header and Workers, which session
// its arguments choose, finding a new session's file, and following one
// session (through trigger) with the CLI's Droid adapter. It knows nothing
// about the stream protocol or HTTP, and never writes to Droid's files or
// settings.
package droid

import (
	"errors"
	"path/filepath"
	"time"
)

// AgentName is session.open's agent name for Droid sessions; the viewer's
// Factory badge matches it.
const AgentName = "Factory AI Droid"

// Config says which checkout and which Factory home the sessions are in.
type Config struct {
	Repo string // the checkout root, absolute
	// Home is the folder holding .factory: $FACTORY_HOME_OVERRIDE, else the
	// user's home; absolute.
	Home string
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

// Session is a Droid session file found by Locate or Latest, or the new one
// Expect waits for: what Follow streams.
type Session struct {
	// ID is the session ID from the file's header; "" for a new session
	// until Follow finds its file.
	ID string
	// Dir is the folder Droid is launched in (Expect, Latest) or ran in
	// (Locate: the header's cwd).
	Dir string
	// CWD is the header's cwd when the file exists, else "".
	CWD string
	// File is the file's path; "" for a new session until Follow finds it.
	File string

	store  *store
	name   string          // File's base name; "" while a new session is expected
	before map[string]bool // Expect: the folder's .jsonl files before launch
}

// Listed is one of the checkout's sessions, as List found it.
type Listed struct {
	ID       string
	File     string
	Dir      string // the header's cwd
	Modified time.Time
	Size     int64
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.Home) {
		return errors.New("droid: the Factory home and the checkout must be absolute paths")
	}
	return nil
}
