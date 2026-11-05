// Package cursor finds a Cursor CLI (cursor-agent) session's transcript,
// watches it through native file notifications, and says when it changed or
// ended. It hands the transcript, with the Cursor adapter, to sessionsource.
// It owns only where Cursor keeps its sessions and when they change: it
// knows nothing about the stream protocol, event shapes or HTTP, and it
// never writes to Cursor's files or settings.
//
// Cursor keeps two trees. The data folder ($CURSOR_DATA_DIR, else ~/.cursor)
// holds each session's transcript, at
// projects/<folder>/agent-transcripts/<id>/<id>.jsonl, where <folder> is
// named after the folder Cursor ran in (folderName). The config folder
// ($CURSOR_CONFIG_DIR, else $XDG_CONFIG_HOME/cursor, else ~/.cursor) holds
// the session list, at chats/<md5 of that folder>/<id>/, with a meta.json
// saying where the session ran and whether it has a conversation.
package cursor

import (
	"errors"
	"path/filepath"
	"time"
)

// AgentName is session.open's agent name for Cursor sessions; the viewer's
// Cursor badge matches it.
const AgentName = "Cursor"

// Config says which checkout and which Cursor folders the sessions are in.
type Config struct {
	Repo string // the checkout root, absolute
	// DataDir is Cursor's data folder, which holds the transcripts
	// ($CURSOR_DATA_DIR, else ~/.cursor), absolute.
	DataDir string
	// ConfigDir is Cursor's config folder, which holds the session list
	// ($CURSOR_CONFIG_DIR, else $XDG_CONFIG_HOME/cursor, else ~/.cursor),
	// absolute.
	ConfigDir string
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
}

// Session is a Cursor session found by Locate or Latest, or expected by
// Expect: what Follow streams.
type Session struct {
	// ID is the session ID: the one Cursor is launched with
	// (--new-session-id or --resume).
	ID string
	// Dir is the folder Cursor is launched in (Expect, Latest) or ran in
	// (Locate: its meta.json's cwd).
	Dir string
	// File is the transcript's path, for messages.
	File string

	folder string // the projects folder named after Dir
	// known is, for a new session (Expect), the session folders the
	// transcripts folder had before Cursor started, so Follow can name the
	// new ones it did not stream should Cursor write no transcript of ID;
	// nil otherwise.
	known map[string]bool
}

// Listed is one of the checkout's sessions, as List found it.
type Listed struct {
	ID       string
	File     string
	Dir      string // the folder it ran in
	Modified time.Time
	Size     int64
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.DataDir) || !filepath.IsAbs(cfg.ConfigDir) {
		return errors.New("cursor: the checkout and Cursor's folders must be absolute paths")
	}
	return nil
}
