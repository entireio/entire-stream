// Package pi finds a Pi session's file, watches it through native file
// notifications, and says when it changed or ended. It hands the file, with
// the Pi adapter, to sessionsource. It owns only where Pi's sessions are and
// when they change: it knows nothing about the stream protocol, event
// shapes or HTTP, and it never writes to Pi's files or settings.
package pi

import (
	"errors"
	"path/filepath"
	"time"
)

// AgentName is session.open's agent name for Pi sessions; the viewer's Pi
// badge matches it.
const AgentName = "Pi"

// Config says which checkout and which Pi home the sessions are in.
type Config struct {
	Repo   string // the checkout root, absolute
	PiHome string // Pi's home ($PI_CODING_AGENT_DIR, else ~/.pi/agent), absolute
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

// Session is a Pi session file found by Locate or Latest, or expected by
// Expect: what Follow streams.
type Session struct {
	// ID is the session ID from the file's header; "" until a new file is
	// written (Follow reads it then).
	ID string
	// Dir is the folder Pi is launched in (Expect) or ran in (Locate,
	// Latest: the header's cwd).
	Dir string
	// CWD is the header's cwd when the file exists and has one, else "".
	CWD string
	// File is the file's path, for messages and for pi --session.
	File string

	store *store
	name  string // File's base name
}

// Listed is one of the checkout's sessions, as List or Latest found it.
type Listed struct {
	ID       string
	File     string
	Dir      string // the folder it ran in (List: its header's cwd; Latest: dir)
	Modified time.Time
	Size     int64
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.PiHome) {
		return errors.New("pi: Pi's home and the checkout must be absolute paths")
	}
	return nil
}
