// Package streamcmd is `entire stream`, the Entire external command that streams
// Claude Code, Pi, Factory AI Droid and Cursor sessions to entire-api's live
// sessions: it parses flags, builds the live stream's layers (claude, pi,
// droid or cursor, sessionsource, livestream, entireapi) and connects them.
// Its commands launch a Claude session (claude), a Pi session (pi), a Droid
// session (droid) or a Cursor session (cursor), stream one that is already
// open (attach) and list the checkout's sessions (list), and version prints
// the build.
package streamcmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/selfupdate"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

const (
	claudeUsage = "entire stream claude [--context NAME] [--no-heads-up] [-- claude-args...]"
	piUsage     = "entire stream pi [--context NAME] [-- pi-args...]"
	droidUsage  = "entire stream droid [--context NAME] [-- droid-args...]"
	cursorUsage = "entire stream cursor [--context NAME] [-- cursor-agent-args...]"
	attachUsage = "entire stream attach claude:<id>|pi:<id>|droid:<id>|cursor:<id> [--context NAME] [--no-heads-up]"
	listUsage   = "entire stream list [--live [--touching [paths...]] [--json] [--context NAME]]"
)

// helpCmd is the help subcommand, of entire stream and of droid.
const helpCmd = "help"

// The local-development overrides of the stream target, from the
// environment only (the dispatcher forwards ENTIRE_* to plugins).
const (
	apiEnv    = "ENTIRE_STREAM_API"     // entire-api base URL instead of the repo's cell
	repoIDEnv = "ENTIRE_STREAM_REPO_ID" // repo ULID instead of the resolved one
)

// claudeHomeEnv selects Claude's home, as it does for claude.
const claudeHomeEnv = "CLAUDE_CONFIG_DIR"

// piHomeEnv selects Pi's home, as it does for pi.
const piHomeEnv = "PI_CODING_AGENT_DIR"

// piSessionDirEnv moves Pi's sessions out of its home's session folders,
// over Pi's sessionDir setting; entire stream pi refuses it as it does the
// setting.
const piSessionDirEnv = "PI_CODING_AGENT_SESSION_DIR"

// claudeAbout describes `entire stream claude` in its -h.
const claudeAbout = `Runs Claude in this terminal and streams its session, and its subagents, to
Entire. Exits with Claude's exit code. Arguments after -- go to Claude:
--resume <id> and --continue resume a session (the --resume picker isn't
supported). While Claude runs, status goes to the session's log,
.entire/tmp/logs/claude-<session ID>.log; the terminal hears only of problems.
When another live session of the repo edits a file this one edited, you hear
of it (the log, a desktop notification) and so does Claude, at its next step,
as information only; --no-heads-up turns that off.
`

// piAbout describes `entire stream pi` in its -h.
const piAbout = `Runs Pi in this terminal and streams its session to Entire. Exits with Pi's
exit code. Arguments after -- go to Pi: --session <file|id> and --continue
resume a session (the --resume picker, --fork, --no-session, --session-dir
and a sessionDir setting aren't supported). While Pi runs, status goes to
the session's log, .entire/tmp/logs/pi-<session ID>.log; the terminal hears
only of problems.
`

// droidAbout describes `entire stream droid` in its -h.
const droidAbout = `Runs Droid in this terminal and streams its session to Entire. Exits with
Droid's exit code. Arguments after -- go to Droid: --resume <id>, resume <id>
and --resume --last resume a session (the picker, --fork, --cwd, --worktree,
session links and exec aren't supported). While Droid runs, status goes to
the session's log, .entire/tmp/logs/droid-<session ID>.log; the terminal
hears only of problems.
`

// cursorAbout describes `entire stream cursor` in its -h.
const cursorAbout = `Runs cursor-agent in this terminal and streams its session to Entire. Exits
with cursor-agent's exit code. Arguments after -- go to cursor-agent:
--resume <id>, --continue and resume resume a session (ls, the --resume
picker, --print, --workspace, --worktree and CURSOR_DATA_DIR aren't
supported). While cursor-agent runs, status goes to the session's log,
.entire/tmp/logs/cursor-<session ID>.log; the terminal hears only of problems.
`

// attachAbout describes `entire stream attach` in its -h.
const attachAbout = `Streams a session that is already open, claude:<session-id>,
pi:<session-id>, droid:<session-id> or cursor:<session-id>, history first,
then live, until Ctrl-C. Ctrl-C leaves the
stream open: the next attach resumes it. Status goes to the session's log,
.entire/tmp/logs/<agent>-<session ID>.log; the terminal hears only of
problems. Get the reference from 'entire stream list'.
`

// listAbout describes `entire stream list` in its -h.
const listAbout = `Lists this checkout's Claude, Pi, Droid and Cursor sessions, newest first,
as claude:<session-id>, pi:<session-id>, droid:<session-id> and
cursor:<session-id>. It needs no login.

With --live, lists the repo's live sessions in Entire instead (everyone's,
with write access to the repo; else your own); with --touching, only those that
edited the paths given (relative to this folder), or with none given the
files changed in the working tree (git status, the first 100).
`

// newFlagSet is a command's flag set; -h prints its synopsis, about,
// flags (if any) and the environment.
func newFlagSet(name, synopsis, about string, errout io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(errout)
	flags.Usage = func() {
		fmt.Fprintf(errout, "Usage: %s\n\n%s", synopsis, about)
		if d := defaults(flags); d != "" {
			fmt.Fprintf(errout, "\nFlags:\n%s", d)
		}
	}
	return flags
}

// defaults is what flags.PrintDefaults prints.
func defaults(flags *flag.FlagSet) string {
	out := flags.Output()
	var b strings.Builder
	flags.SetOutput(&b)
	flags.PrintDefaults()
	flags.SetOutput(out)
	return b.String()
}

// entireBin is the entire CLI that gives the token ('entire auth token')
// and the repo target ('entire repo view --json'), from PATH.
const entireBin = "entire"

// streamOptions are the flags of the commands that stream (claude, attach).
type streamOptions struct {
	context   string
	noHeadsUp bool // --no-heads-up (claude and attach only)
}

func (o *streamOptions) define(flags *flag.FlagSet) {
	flags.StringVar(&o.context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
}

// defineHeadsUp adds --no-heads-up, of the commands that stream Claude
// sessions.
func (o *streamOptions) defineHeadsUp(flags *flag.FlagSet) {
	flags.BoolVar(&o.noHeadsUp, "no-heads-up", false, "Claude sessions: don't tell (the log, the desktop, Claude) of other live sessions editing the same files")
}

// usage is the command's help: what it does, its commands and its flag.
func usage() string {
	return `Stream Claude Code, Pi, Droid and Cursor sessions to Entire, live.

Usage:
  ` + claudeUsage + `
      run Claude here and stream it
  ` + piUsage + `
      run Pi here and stream it
  ` + droidUsage + `
      run Droid here and stream it
  ` + cursorUsage + `
      run Cursor (cursor-agent) here and stream it
  ` + attachUsage + `
      stream an open session until Ctrl-C
  ` + listUsage + `
      this checkout's sessions; --live: the repo's live sessions in Entire
  ` + versionUsage + `
      this build's version

Flags:
` + defaults(attachFlags(&streamOptions{}, io.Discard)) + `
Run 'entire stream <command> -h' for details. Secrets are redacted with the
built-in rules only: the repo's own redaction settings are not applied yet.
`
}

// ExitCodeError carries the exit code of the agent `entire stream claude`,
// `entire stream pi`, `entire stream droid` or `entire stream cursor` ran, so
// the command exits with it. It is never 0.
type ExitCodeError struct {
	Code  int
	Agent string // the program that exited, "claude", "pi", "droid" or "cursor-agent"
}

func (e *ExitCodeError) Error() string {
	return fmt.Sprintf("%s exited with status %d", e.Agent, e.Code)
}

// Run is the command's entry point, with injectable I/O for tests.
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(errout, usage())
		return errors.New("missing subcommand")
	}
	switch args[0] {
	case claudeBinName, piBinName, droidBinName, cursorAgent, "attach":
		// Testers stay on the latest release (temporary, see selfupdate).
		selfupdate.Start(ctx, version, errout)
	}
	switch args[0] {
	case "agent-help":
		return agentHelp(args[1:], out)
	case "-h", "-help", "--help", helpCmd:
		fmt.Fprint(out, usage())
		return nil
	case "claude":
		return runClaude(ctx, args[1:], in, out, errout)
	case "pi":
		return runPi(ctx, args[1:], in, out, errout)
	case droidBinName:
		return runDroid(ctx, args[1:], in, out, errout)
	case cursorAgent:
		return runCursor(ctx, args[1:], in, out, errout)
	case "attach":
		return runAttach(ctx, args[1:], errout)
	case "list":
		return runList(ctx, args[1:], out, errout)
	case headsUpCmd: // hidden: the Claude hooks of `entire stream claude` run it
		return runHeadsUp(args[1:], in, out)
	case "version":
		return runVersion(args[1:], out, errout)
	}
	fmt.Fprint(errout, usage())
	return fmt.Errorf("unknown subcommand %q", args[0])
}

func agentHelp(args []string, out io.Writer) error {
	if len(args) > 0 && args[len(args)-1] == "--json" {
		help := struct {
			Name     string `json:"name"`
			Audience string `json:"audience"`
			Help     string `json:"help"`
		}{"stream", "user-owned", usage()}
		if err := json.NewEncoder(out).Encode(help); err != nil {
			return fmt.Errorf("write agent help: %w", err)
		}
		return nil
	}
	if _, err := io.WriteString(out, usage()); err != nil {
		return fmt.Errorf("write help: %w", err)
	}
	return nil
}

// checkoutAndHome resolves the checkout (git's root of the current folder)
// and Claude's home ($CLAUDE_CONFIG_DIR, else ~/.claude).
func checkoutAndHome(ctx context.Context) (*gitCheckout, string, error) {
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return nil, "", fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := claudeHome(os.Getenv(claudeHomeEnv))
	if err != nil {
		return nil, "", err
	}
	return project, home, nil
}

// streaming is what claude and attach stream with: the stream client and
// the starter that prints each session's link.
type streaming struct {
	client  *livestream.Client
	starter *linkStarter
	// edited is signalled (buffered, never blocking) when a session's
	// files.edited event is produced.
	edited chan struct{}
}

// startStreaming prepares the state directory (kept out of git), checks
// the credentials, opens the stream client on the state directory for the
// sessions of agent ("Claude" or "Pi") and claims session id, so a session
// another observer streams is refused before anything starts. An empty id
// (a new Pi session, whose ID comes from its file) claims nothing yet: its
// stream claims it when it opens. The caller closes the client.
// command is who streams, as the lock file of a session claimed says (e.g.
// "entire stream claude"); a session another run streams fails with a
// *SessionStreamedError, before the credentials are checked, its detail in
// the session's log.
func startStreaming(ctx context.Context, o streamOptions, project *gitCheckout, id string, status *statusWriter, agent, command string) (*streaming, error) {
	if err := ensureStateDir(project.Repo); err != nil {
		return nil, err
	}
	if err := project.ensureExcluded(ctx, streamsDir+"/session.json", excludeRule, "# Live stream state (entire-stream)"); err != nil {
		return nil, fmt.Errorf("keep %s out of git: %w", stateDir, err)
	}
	creds := newCredentials(o, project.Repo)
	client := livestream.NewClient(livestream.Config{
		Credentials: creds,
		StateDir:    filepath.Join(project.Repo, streamsDir),
		Holder:      command,
		Report:      status.line,
	})
	if err := client.Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("start the live stream: %w", err)
	}
	if id != "" {
		if err := client.Claim(id); err != nil {
			client.Close()
			if errors.Is(err, livestream.ErrSessionLocked) {
				return nil, status.refused(project.Repo, id, err)
			}
			return nil, fmt.Errorf("start the live stream: %w", err)
		}
	}
	status.baseline(project.Repo)
	apiURL, repoID, err := checkCredentials(ctx, creds, status)
	if err != nil {
		client.Close()
		return nil, err
	}
	if apiURL != "" {
		status.printf("streaming %s sessions of %s to %s (repo %s); secrets redacted (built-in rules; the repo's redaction settings are not applied yet)", agent, project.Repo, apiURL, repoID)
	}
	edited := make(chan struct{}, 1)
	starter := &linkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{
			CLIVersion: cliVersion(ctx, creds, status.line),
			Report:     func(msg string) { status.line(agent + " " + msg) },
			// A signal waiting already covers this one: the heads-up asks
			// once after the latest.
			Edited: func(string) {
				select {
				case edited <- struct{}{}:
				default:
				}
			},
		}),
		link: func(id string) {
			_ = status.toSessionLog(project.Repo, id) //nolint:errcheck // a new Pi or Droid session's log, now that its ID is known; else the lines stay kept
			status.line(liveLink(id, apiURL, repoID))
		},
	}
	return &streaming{client: client, starter: starter, edited: edited}, nil
}

// newCredentials is the token and target of checkout repo, for login
// o.context, with the local-development overrides of the environment.
func newCredentials(o streamOptions, repo string) *entireapi.Resolver {
	var opts []entireapi.Option
	if api := os.Getenv(apiEnv); api != "" {
		opts = append(opts, entireapi.WithAPIURL(api))
	}
	if repoID := os.Getenv(repoIDEnv); repoID != "" {
		opts = append(opts, entireapi.WithRepoID(repoID))
	}
	return entireapi.New(entireBin, o.context, repo, opts...)
}

// SessionStreamedError is the command's error when the session it would
// stream is already streamed by another run on the checkout (it holds the
// session's stream state lock): which run, when it is known, and what to do.
// Err is the refusal itself, a *livestream.LockedError with the lock file
// (errors.Is finds livestream.ErrSessionLocked); it goes to the session's
// log, not to the terminal.
type SessionStreamedError struct {
	SessionID string
	Holder    livestream.Holder // the run streaming it; zero when unknown
	Err       error
}

// Error is short: the session, the pid streaming it when known, and what
// to do; the holder's command and since when are in Holder and the log.
func (e *SessionStreamedError) Error() string {
	msg := "session " + e.SessionID + " is already being streamed"
	if e.Holder.PID > 0 {
		msg += fmt.Sprintf(" by pid %d", e.Holder.PID)
	}
	return msg + ": stop that one first, or stream another session"
}

func (e *SessionStreamedError) Unwrap() error { return e.Err }

// refused is the *SessionStreamedError for session id, which err (Claim's
// ErrSessionLocked) refused, naming the run that holds it while that run is
// still running; err, the whole refusal, goes to the session's log with the
// lines so far, and the log ends.
func (s *statusWriter) refused(repo, id string, err error) error {
	e := &SessionStreamedError{SessionID: id, Err: err}
	if le, ok := errors.AsType[*livestream.LockedError](err); ok && processRunning(le.Holder.PID) {
		e.Holder = le.Holder
	}
	s.printf("not streaming: %v", err)
	_ = s.toSessionLog(repo, id) //nolint:errcheck // best effort: the error says what matters
	s.mu.Lock()
	s.endLog()
	s.mu.Unlock()
	return e
}

// piHome resolves Pi's home as Pi does: home, else ~/.pi/agent; "~" and a
// leading "~/" are the user's home.
func piHome(home string) (string, error) {
	if home == "" || home == "~" || strings.HasPrefix(home, "~/") {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		switch home {
		case "":
			home = filepath.Join(userHome, ".pi", "agent")
		case "~":
			home = userHome
		default:
			home = filepath.Join(userHome, home[2:])
		}
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Pi home: %w", err)
	}
	return abs, nil
}
