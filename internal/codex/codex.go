// Package codex finds a Codex session's saved rollout files in Codex's home
// ($CODEX_HOME/sessions/<y>/<m>/<d>/), watches them through trigger's file
// watch, and hands their lines, in order, with the CLI's Codex
// rollout adapter, to sessionsource. A session `entire stream codex`
// launches is found as the first new rollout of the launch folder, or is
// the one it resumes, located by its ID. Codex writes
// each item to its rollout once it completes, so each step streams once it
// completes. It only observes: it never runs Codex and never writes to
// Codex's files or settings. It knows nothing about the stream protocol,
// event shapes or HTTP.
package codex

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// AgentName is session.open's agent name for Codex sessions.
const AgentName = "Codex"

// Config says which checkout and which Codex home the sessions are in.
type Config struct {
	Repo string // the checkout root, absolute
	// CodexHome is Codex's home ($CODEX_HOME, else ~/.codex), absolute: the
	// rollouts are in its sessions folder.
	CodexHome string
	// Report receives user-visible status lines (never transcript content).
	// Nil discards them.
	Report func(string)
	// Notice receives the lines meant for the terminal once codex exited
	// (its TUI is gone): why the stream still runs. Nil discards them.
	Notice func(string)
	// TurnIdle bounds, once codex exited while a turn ran, how long the
	// stream waits for the session's files to grow before it stops, leaving
	// the stream open. Zero means 5 minutes.
	TurnIdle time.Duration
	// Quit, closed once codex exited (a Ctrl-C then, agentrun's
	// LaunchConfig.Quit: the user ends the session), closes the session now,
	// without the rest of a turn Codex still runs (Notice says so). Nil
	// never closes.
	Quit <-chan struct{}
	// Again is the command that streams session id again, for the lines
	// that say a stream was left open or cut short: under `entire stream
	// attach`, which doesn't own codex, another attach. Nil means
	// 'entire stream codex -- resume <id>'.
	Again func(id string) string
	// FinalFlush bounds, once Follow's end is closed, sending what the ended
	// session still has, session.close included. Zero means 5 s.
	FinalFlush time.Duration
	// Claim takes a session's stream state lock before its logs are touched (written or removed)
	// (the stream client's Claim); an error refuses the session. Nil claims
	// nothing (the stream's Start still does).
	Claim func(id string) error
	// OtherCodex lists the processes of another interactive codex (not the
	// one this run launched) whose folder is dir, for telling a new session
	// apart; an error means it couldn't tell. Nil checks nothing.
	OtherCodex func(dir string) ([]int, error)

	// limits are the follow's bounds on its subagents and its test hooks;
	// follow fills each zero field with its default.
	limits limits
}

// limits bound how a follow follows its subagents; tests change them.
type limits struct {
	// children bounds the subagents a session streams in a run (not
	// dropped; finished ones count until the root ends), and through it
	// those tracked and the day folders watched for them (trackedPer,
	// foldersPer); zero means maxSubagents.
	children int
	// minRetry and maxRetry bound a subagent's wait between looks while
	// its rollout isn't found or its stream can't start (child.later);
	// zero means the defaults, 1 s and 30 s.
	minRetry, maxRetry time.Duration
	// failWatch, when set, fails the watch of a day folder (y/m/d) it
	// returns an error for (tests).
	failWatch func(day string) error
	// opened, when set, is told the name of each subagent's file the
	// follower opens for its own reads (tests).
	opened func(name string)
}

// withDefaults is l, each zero field its default.
func (l limits) withDefaults() limits {
	l.children = cmp.Or(l.children, maxSubagents)
	l.minRetry = cmp.Or(l.minRetry, minRetry)
	l.maxRetry = cmp.Or(l.maxRetry, maxRetry)
	return l
}

func (cfg Config) report(s string) {
	if cfg.Report != nil {
		cfg.Report(s)
	}
}

func (cfg Config) again(id string) string {
	if cfg.Again != nil {
		return cfg.Again(id)
	}
	return "entire stream codex -- resume " + id
}

func (cfg Config) notice(s string) {
	if cfg.Notice != nil {
		cfg.Notice(s)
	}
}

func checkConfig(cfg Config) error {
	if !filepath.IsAbs(cfg.Repo) || !filepath.IsAbs(cfg.CodexHome) {
		return errors.New("codex: Codex's home and the checkout must be absolute paths")
	}
	return nil
}

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

// Session is what Follow streams: a session Resume located (its rollout
// known) or the new one Expect waits for.
type Session struct {
	// ID is the session ID; "" for a new session until Follow finds its
	// rollout.
	ID string
	// Dir is the folder codex runs in: the launch folder (Expect) or the
	// session's cwd (Resume).
	Dir string

	rollout  Rollout         // Resume: the session's first file
	before   map[string]bool // Expect: the day folders' files before launch, "y/m/d/name"
	launched time.Time       // Expect: when; the day folders looked in start at its day
}

// NotStreaming starts every Report line that means Follow refused a
// session's rollout, could not tell which new rollout is the session, or
// leaves another session of the folder unstreamed, and no other: the
// command keeps those lines for its summary.
const NotStreaming = "Not streaming Codex session"

// Listed is one of the checkout's sessions, as List or Latest found it.
type Listed struct {
	ID      string
	Dir     string // the session's cwd
	Updated time.Time
}

var (
	// ErrInvalidID: a session ID that isn't a UUID.
	ErrInvalidID = errors.New("not a Codex session ID (a UUID)")
	// ErrUnknownSession: Codex has no saved session with the ID (or, for
	// Latest, the folder has none).
	ErrUnknownSession = errors.New("no such Codex session")
	// ErrOutsideCheckout: the session ran, or Codex is launched, outside the
	// checkout.
	ErrOutsideCheckout = errors.New("the Codex session is not in this checkout")
)

// idPattern is a generic UUID (Codex's session IDs are UUIDv7), lower case
// only, so an ID is also a safe, unique file name.
var idPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidID reports whether id is a Codex session ID: a lower-case UUID.
func ValidID(id string) bool { return idPattern.MatchString(id) }

func checkID(id string) error {
	if !ValidID(id) {
		return fmt.Errorf("%w: %q", ErrInvalidID, id)
	}
	return nil
}

// resolve is path cleaned, with its links resolved when it exists.
func resolve(path string) string {
	path = filepath.Clean(path)
	if r, err := filepath.EvalSymlinks(path); err == nil {
		return r
	}
	return path
}

// printable is s, quoted when it holds characters that aren't printable,
// for status lines (paths and names come from Codex's files).
func printable(s string) string {
	if strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
		return strconv.Quote(s)
	}
	return s
}
