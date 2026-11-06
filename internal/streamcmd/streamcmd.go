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
	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/spf13/cobra"
)

const (
	claudeUsage = "entire stream claude [--context NAME] [-- claude-args...]"
	piUsage     = "entire stream pi [--context NAME] [-- pi-args...]"
	droidUsage  = "entire stream droid [--context NAME] [-- droid-args...]"
	cursorUsage = "entire stream cursor [--context NAME] [-- cursor-agent-args...]"
	attachUsage = "entire stream attach claude:<id>|pi:<id>|droid:<id>|cursor:<id> [--context NAME]"
	listUsage   = "entire stream list"
)

// helpCmd is droid's help subcommand.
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
const claudeAbout = `Runs Claude in this terminal and streams the session to Entire while it
runs. Arguments after -- go to Claude.

Examples:
  entire stream claude
  entire stream claude -- --resume <session-id>
  entire stream claude -- --continue

Log: .entire/tmp/logs/claude-<session-id>.log
`

// piAbout describes `entire stream pi` in its -h.
const piAbout = `Runs Pi in this terminal and streams the session to Entire while it runs.
Arguments after -- go to Pi.

Examples:
  entire stream pi
  entire stream pi -- --session <session-id>
  entire stream pi -- --continue

Log: .entire/tmp/logs/pi-<session-id>.log
`

// droidAbout describes `entire stream droid` in its -h.
const droidAbout = `Runs Droid in this terminal and streams the session to Entire while it
runs. Arguments after -- go to Droid.

Examples:
  entire stream droid
  entire stream droid -- --resume <session-id>
  entire stream droid -- --resume --last

Log: .entire/tmp/logs/droid-<session-id>.log
`

// cursorAbout describes `entire stream cursor` in its -h.
const cursorAbout = `Runs cursor-agent in this terminal and streams the session to Entire while
it runs. Arguments after -- go to cursor-agent.

Examples:
  entire stream cursor
  entire stream cursor -- --resume <session-id>
  entire stream cursor -- --continue

Log: .entire/tmp/logs/cursor-<session-id>.log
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
cursor:<session-id>.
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
type streamOptions struct{ context string }

func (o *streamOptions) define(flags *flag.FlagSet) {
	flags.StringVar(&o.context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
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
	root := newRootCmd(in, out, errout)
	root.SetArgs(args)
	return root.ExecuteContext(ctx) //nolint:wrapcheck // the subcommand's own error, as main reports it
}

// newRootCmd is entire stream: it does nothing itself, so cobra lists its
// subcommands. Each subcommand parses its own arguments (flags, -h and
// what follows --), so cobra passes them through untouched.
func newRootCmd(in io.Reader, out, errout io.Writer) *cobra.Command {
	root := &cobra.Command{
		Use:         "stream",
		Annotations: map[string]string{cobra.CommandDisplayNameAnnotation: "entire stream"},
		Short:       "Stream Claude Code, Pi, Droid and Cursor sessions to Entire, live",
		// main prints the error; an agent's exit code is not a usage error.
		SilenceErrors:     true,
		SilenceUsage:      true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
	}
	root.SetIn(in)
	root.SetOut(out)
	root.SetErr(errout)
	sub := func(name, short string, run func(ctx context.Context, args []string) error) *cobra.Command {
		cmd := &cobra.Command{
			Use:                name,
			Short:              short,
			DisableFlagParsing: true,
			RunE:               func(cmd *cobra.Command, args []string) error { return run(cmd.Context(), args) },
		}
		// entire stream help <name> is the subcommand's own -h.
		cmd.SetHelpFunc(func(cmd *cobra.Command, _ []string) { _ = run(cmd.Context(), []string{"-h"}) }) //nolint:errcheck // -h's flag.ErrHelp
		return cmd
	}
	root.AddCommand(
		sub(claudeBinName, "Run Claude here and stream it", func(ctx context.Context, args []string) error {
			return runClaude(ctx, args, in, out, errout)
		}),
		sub(piBinName, "Run Pi here and stream it", func(ctx context.Context, args []string) error {
			return runPi(ctx, args, in, out, errout)
		}),
		sub(droidBinName, "Run Droid here and stream it", func(ctx context.Context, args []string) error {
			return runDroid(ctx, args, in, out, errout)
		}),
		sub(cursorAgent, "Run Cursor (cursor-agent) here and stream it", func(ctx context.Context, args []string) error {
			return runCursor(ctx, args, in, out, errout)
		}),
		sub("attach", "Stream a session that is already open, until Ctrl-C", func(ctx context.Context, args []string) error {
			return runAttach(ctx, args, errout)
		}),
		sub("list", "List this checkout's sessions", func(ctx context.Context, args []string) error {
			return runList(ctx, args, out, errout)
		}),
		sub(versionCmd, "Print this build's version", func(_ context.Context, args []string) error {
			return runVersion(args, out, errout)
		}),
	)
	agentHelpCmd := sub("agent-help", "Help for agents, as text or --json", func(_ context.Context, args []string) error {
		var help strings.Builder
		root.InitDefaultHelpFlag() // as entire stream -h shows it
		root.SetOut(&help)
		err := root.Help()
		root.SetOut(out)
		if err != nil {
			return fmt.Errorf("write help: %w", err)
		}
		return agentHelp(args, help.String(), out)
	})
	agentHelpCmd.Hidden = true
	root.AddCommand(agentHelpCmd)
	return root
}

// agentHelp is entire stream agent-help: help, the root's help, as text,
// or with --json as the plugin's JSON help.
func agentHelp(args []string, help string, out io.Writer) error {
	if len(args) > 0 && args[len(args)-1] == "--json" {
		v := struct {
			Name     string `json:"name"`
			Audience string `json:"audience"`
			Help     string `json:"help"`
		}{"stream", "user-owned", help}
		if err := json.NewEncoder(out).Encode(v); err != nil {
			return fmt.Errorf("write agent help: %w", err)
		}
		return nil
	}
	if _, err := io.WriteString(out, help); err != nil {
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
	var opts []entireapi.Option
	if api := os.Getenv(apiEnv); api != "" {
		opts = append(opts, entireapi.WithAPIURL(api))
	}
	if repoID := os.Getenv(repoIDEnv); repoID != "" {
		opts = append(opts, entireapi.WithRepoID(repoID))
	}
	creds := entireapi.New(entireBin, o.context, project.Repo, opts...)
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
	starter := &linkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{
			CLIVersion: cliVersion(ctx, creds, status.line),
			Report:     func(msg string) { status.line(agent + " " + msg) },
		}),
		link: func(id string) {
			_ = status.toSessionLog(project.Repo, id) //nolint:errcheck // a new Pi or Droid session's log, now that its ID is known; else the lines stay kept
			status.line(liveLink(id, apiURL, repoID))
		},
	}
	return &streaming{client: client, starter: starter}, nil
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
