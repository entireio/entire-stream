// Package opencode finds an OpenCode session, follows it as it changes, and
// says when it changed or ended. It hands a transcript, with the OpenCode
// adapter, to sessionsource. It owns only where OpenCode keeps its sessions
// and when they change: it knows nothing about the stream protocol, event
// shapes or HTTP, and it never writes to OpenCode's files or settings.
//
// OpenCode keeps its sessions in a SQLite database
// ($XDG_DATA_HOME/opencode/opencode.db, else ~/.local/share/opencode, unless
// OPENCODE_DB or the build's release channel names another: FindDatabase),
// rewriting a message's rows while it grows, so there is no transcript file
// to follow. This package asks opencode itself: `opencode session list
// --format json` for the sessions (one project's: every checkout of the
// repository, so each is checked against this one by its folder) and
// `opencode export <id>` for one session's messages, run again whenever the
// database changes (OpenCode 2's `session list` and `session export`, with
// --standalone so no background service is started or used). Each export's messages, redacted, are appended to a log
// of this package's own (.entire/tmp/opencode/<id>.redacted.jsonl) when they
// changed, and a message the session no longer has gets a drop line there:
// that log is the transcript sessionsource streams.
//
// A subagent is another OpenCode session, which a task call (OpenCode 2's
// subagent call, which the CLI normalizes to one) names, running or done.
// Its export must name the session that launched it as its parent
// (info.parentID); it is then logged the same way in
// .entire/tmp/opencode/<root>.subagents/<child>.redacted.jsonl, with its
// launcher's stream ID in <child>.parent, and streams as <root>:agent:<child>,
// a child session of its launcher's stream. A subagent is exported only
// while it is active, and once more after.
package opencode

import (
	"errors"
	"path/filepath"
	"regexp"
	"time"
)

// AgentName is session.open's agent name for OpenCode sessions; the CLI
// names the agent so.
const AgentName = "OpenCode"

// Config says which checkout, which opencode and which OpenCode data folder
// the sessions are in.
type Config struct {
	Repo string // the checkout root, absolute
	// Bin is the opencode run to list and export sessions, absolute.
	Bin string
	// Version picks the commands Bin takes (DetectVersion).
	Version Version
	// DataDir is OpenCode's data folder, which holds its database
	// ($XDG_DATA_HOME/opencode, else ~/.local/share/opencode), absolute.
	DataDir string
	// Database is OpenCode's database file, absolute (FindDatabase); ""
	// is DataDir's opencode.db.
	Database string
	// Report receives user-visible status lines (never session content).
	// Nil discards them.
	Report func(string)
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
	// Claimed says the caller holds the stream state lock of the session
	// Follow is given by ID (agentrun.StartStreaming's Claim): no other run
	// writes its log, so Follow exports it into the log before starting its
	// stream, which then starts with the conversation so far, not an empty
	// log (a first Flush then waits for it: attach's "streaming"). Without
	// it, or for a session Follow discovers, the stream starts first.
	Claimed bool
}

// Session is an OpenCode session found by Locate or Latest, or expected by
// Expect: what Follow streams.
type Session struct {
	// ID is the session ID; "" for a new session (Expect) until Follow
	// finds it.
	ID string
	// Dir is the folder OpenCode is launched in (Expect) or ran in (Locate,
	// Latest: its session's directory).
	Dir string

	// known is, for a new session (Expect), the sessions OpenCode had
	// before it started, so Follow can tell the new one; nil otherwise.
	known map[string]bool
	found bool // from Expect, Locate or Latest
}

// Listed is one of the checkout's sessions, as List found it: its session
// log here.
type Listed struct {
	ID       string
	Modified time.Time // the log's last write
	Size     int64     // the log's size
	// ExportFailed: the session's last export failed, so its log lacks the
	// session's last changes (while a run streams it, or when one stopped).
	ExportFailed bool
}

// sessionIDPattern is what an OpenCode session ID is: "ses_" and letters
// and digits. It never is a path, an option or a terminal escape.
var sessionIDPattern = regexp.MustCompile(`^ses_[0-9A-Za-z]{1,100}$`)

// ValidID reports whether id is an OpenCode session ID.
func ValidID(id string) bool { return sessionIDPattern.MatchString(id) }

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.Bin) || !filepath.IsAbs(cfg.DataDir) || !filepath.IsAbs(cfg.database()) {
		return errors.New("opencode: the checkout, opencode, OpenCode's data folder and its database must be absolute paths")
	}
	return nil
}

// database is OpenCode's database file: Database, else DataDir's
// opencode.db.
func (cfg Config) database() string {
	if cfg.Database != "" {
		return cfg.Database
	}
	return filepath.Join(cfg.DataDir, defaultDB)
}
