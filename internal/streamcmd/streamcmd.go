// Package streamcmd is `entire stream`, the Entire external command that streams
// Claude Code, Pi and Codex sessions to entire-api's live sessions: it parses
// flags, builds the live stream's layers (claude, pi or codex, sessionsource,
// livestream, entireapi) and connects them. Its commands launch a Claude
// session (claude), a Pi session (pi) or a Codex session (codex), stream one
// that is already open (attach) and list the checkout's sessions (list).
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
)

const (
	claudeUsage = "entire stream claude [--context NAME] [-- claude-args...]"
	piUsage     = "entire stream pi [--context NAME] [-- pi-args...]"
	codexUsage  = "entire stream codex [--context NAME] [-- codex-args...]"
	attachUsage = "entire stream attach claude:<id>|pi:<id>|codex:<id> [--context NAME]"
	listUsage   = "entire stream list"
)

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

// codexHomeEnv selects Codex's home, as it does for codex.
const codexHomeEnv = "CODEX_HOME"

// piSessionDirEnv moves Pi's sessions out of its home's session folders,
// over Pi's sessionDir setting; entire stream pi refuses it as it does the
// setting.
const piSessionDirEnv = "PI_CODING_AGENT_SESSION_DIR"

// claudeAbout describes `entire stream claude` in its -h.
const claudeAbout = `Runs Claude in this terminal and streams its session, and its subagents, to
Entire. Exits with Claude's exit code. Arguments after -- go to Claude:
--resume <id> and --continue resume a session (the --resume picker isn't
supported). While Claude runs, status goes to .entire/tmp/stream.log.
`

// piAbout describes `entire stream pi` in its -h.
const piAbout = `Runs Pi in this terminal and streams its session to Entire. Exits with Pi's
exit code. Arguments after -- go to Pi: --session <file|id> and --continue
resume a session (the --resume picker, --fork, --no-session, --session-dir
and a sessionDir setting aren't supported). While Pi runs, status goes to
.entire/tmp/stream.log.
`

// codexAbout describes `entire stream codex` in its -h.
const codexAbout = `Runs Codex in this terminal on Codex's app-server daemon (it adds
--remote unix:// and -C <folder>) and streams its session to Entire. Exits
with Codex's exit code. Arguments after -- go to Codex: resume <id> and
resume --last resume a session (the resume picker, resume by name, other
subcommands, --no-daemon, --remote, -C/--cd, --worktree, -h and -V aren't
supported). While Codex runs, status goes to .entire/tmp/stream.log.
`

// attachAbout describes `entire stream attach` in its -h.
const attachAbout = `Streams a session that is already open, claude:<session-id>,
pi:<session-id> or codex:<session-id>, history first, then live, until
Ctrl-C. Ctrl-C leaves the stream open: the next attach resumes it. Get the
reference from 'entire stream list'. A Codex session (plain codex, codex
exec, an IDE's or the daemon's) is followed through its saved session file
in Codex's home ($CODEX_HOME, else ~/.codex): each step appears once it
completes.
`

// listAbout describes `entire stream list` in its -h.
const listAbout = `Lists this checkout's Claude, Pi and Codex sessions, newest first, as
claude:<session-id>, pi:<session-id> and codex:<session-id>. Codex's are
listed only while its daemon runs.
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

// usage is the command's help: what it does, its commands and its flag.
func usage() string {
	return `Stream Claude Code, Pi and Codex sessions to Entire, live.

Usage:
  ` + claudeUsage + `
      run Claude here and stream it
  ` + piUsage + `
      run Pi here and stream it
  ` + codexUsage + `
      run Codex here and stream it
  ` + attachUsage + `
      stream an open session until Ctrl-C
  ` + listUsage + `
      this checkout's sessions

Flags:
` + defaults(attachFlags(&streamOptions{}, io.Discard)) + `
Run 'entire stream <command> -h' for details. Content is not redacted yet.
`
}

// ExitCodeError carries the exit code of the agent `entire stream claude` or
// `entire stream pi` ran, so the command exits with it. It is never 0.
type ExitCodeError struct {
	Code  int
	Agent string // the program that exited, "claude" or "pi"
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
	case "agent-help":
		return agentHelp(args[1:], out)
	case "-h", "-help", "--help", "help":
		fmt.Fprint(out, usage())
		return nil
	case "claude":
		return runClaude(ctx, args[1:], in, out, errout)
	case "pi":
		return runPi(ctx, args[1:], in, out, errout)
	case codexBinName:
		return runCodex(ctx, args[1:], in, out, errout)
	case "attach":
		return runAttach(ctx, args[1:], errout)
	case "list":
		return runList(ctx, args[1:], out, errout)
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
}

// startStreaming prepares the state directory (kept out of git), checks
// the credentials, opens the stream client on the state directory for the
// sessions of agent ("Claude" or "Pi") and claims session id, so a session
// another observer streams is refused before anything starts. An empty id
// (a new Pi session, whose ID comes from its file) claims nothing yet: its
// stream claims it when it opens. The caller closes the client.
func startStreaming(ctx context.Context, o streamOptions, project *gitCheckout, id string, status *statusWriter, agent string) (*streaming, error) {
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
	apiURL, repoID, err := checkCredentials(ctx, creds, status)
	if err != nil {
		return nil, err
	}
	if apiURL != "" {
		status.printf("streaming %s sessions of %s to %s (repo %s); content is NOT redacted", agent, project.Repo, apiURL, repoID)
	}
	client := livestream.NewClient(livestream.Config{
		Credentials: creds,
		StateDir:    filepath.Join(project.Repo, streamsDir),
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
				return nil, fmt.Errorf("start the live stream: %w; another 'entire stream claude', 'entire stream pi', 'entire stream codex' or 'entire stream attach' streams session %s: stop that one first, or stream another session", err, id)
			}
			return nil, fmt.Errorf("start the live stream: %w", err)
		}
	}
	starter := &linkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{
			CLIVersion: cliVersion(ctx, creds, status.line),
			Report:     func(msg string) { status.line(agent + " " + msg) },
		}),
		link: func(id string) { status.line(liveLink(id, apiURL, repoID)) },
	}
	return &streaming{client: client, starter: starter}, nil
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
