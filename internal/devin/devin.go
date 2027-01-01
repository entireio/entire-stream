// Package devin finds a Devin CLI session, follows it as it changes, and
// says when it changed or ended. It hands a transcript, with its own
// adapter, to sessionsource. It owns only where Devin keeps its sessions
// and when they change: it knows nothing about the stream protocol, event
// shapes or HTTP, and it never writes to Devin's files or settings.
//
// Devin keeps its sessions in a SQLite database and has no command that
// prints one while it runs, so this package reads the database itself, read
// only. A session's messages are a forest of rows: Devin stores the
// conversation again under new row IDs when a session is resumed or its
// system messages change, so only the chain that ends at the session's
// newest message is the conversation (conversation.go), and only a
// message's own ID is stable. Each message is written, redacted, as a
// snapshot line (snapshot.go), which the adapter turns into a record.
//
// What it reads was recorded from Devin CLI 3000.18.13
// (testdata/*.json, cut down to the rows and fields that
// matter, with Devin's own prompts replaced). A compacted session
// was not: how one is followed comes from the CLI's own query for copying a
// session.
package devin

import (
	"errors"
	"path/filepath"
	"regexp"
	"time"
)

// AgentName is session.open's agent name for Devin sessions.
const AgentName = "Devin"

// Config says which checkout and which Devin database the sessions are in.
type Config struct {
	Repo string // the checkout root, absolute
	// Database is Devin's session database file, absolute. It may not exist
	// yet: Devin creates it on its first run.
	Database string
	// Report receives user-visible status lines (never session content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

// Session is the Devin session Follow streams: one there already (Locate,
// Latest), or the new one Expect waits for.
type Session struct {
	ID  string // "" until a new session is found
	Dir string // the folder it runs in
	// Launched is when the devin this run started for it was started: only
	// what is said from then on is streamed (belonging).
	Launched time.Time

	// known are the sessions Devin had before, with when each was last
	// active: one new in Dir since is this session's, or, once it is known,
	// reported as not streamed, as is one used again. Nil when they were not
	// noted.
	known map[string]int64
}

// sessionIDPattern is what this package takes as a Devin session ID: Devin
// makes them of words ("snapdragon-layer"). It never is a path, an option or
// a terminal escape, and entire-api takes it as a session ID.
var sessionIDPattern = regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z_-]{0,127}$`)

// ValidID reports whether id can be a Devin session ID.
func ValidID(id string) bool { return sessionIDPattern.MatchString(id) }

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.Database) {
		return errors.New("devin: the checkout and Devin's database must be absolute paths")
	}
	return nil
}
