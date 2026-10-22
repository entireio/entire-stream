// Package livecmd is `entire live`, the Entire external command that streams
// Claude Code sessions to entire-api's live sessions: it parses flags, builds
// the live stream's layers (claude, sessionsource, livestream, entireapi) and
// connects them. Its commands launch a new Claude session (claude), stream
// one that is already open (attach) and list the checkout's sessions (list).
// It has nothing to do with the ACP prototype (`entire stream`).
package livecmd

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
	claudeUsage = "entire live claude [flags] [-- claude-args...]"
	attachUsage = "entire live attach claude:<session-id> [flags]"
	listUsage   = "entire live list [flags]"
)

// streamingAbout is what claude and attach share, in their help.
const streamingAbout = `It needs an 'entire login' and a repo onboarded to Entire (a GitHub origin
remote). Content is NOT redacted yet: use it only in local or trusted
environments. Nothing is written to Claude's settings or files. Stream state
is kept in .entire/tmp/ (kept out of git); one 'entire live claude' or
'attach' streams a checkout at a time.
`

// claudeAbout describes `entire live claude`, in `entire live agent-help`
// and in `entire live claude -h`.
const claudeAbout = `claude runs claude with the arguments after -- in this terminal and streams
its session, and its subagents, to entire-api's live sessions (entire.io shows
them live, read-only). It exits with claude's exit code. Claude runs in the
current folder if it is inside the checkout, else in the checkout root.

The session's ID must be known before claude starts, from claude's arguments:
  none of these        a new session: --session-id <new uuid> is added
  --session-id <uuid>  that session
  --resume <id>, -r    that session (a closed one gets a new stream)
  --continue, -c       the newest session of claude's folder, passed as
                       --resume <id> instead
Refused: --resume without an ID (claude's picker) and --fork-session without
--session-id. /clear or /resume inside claude switch to a session that isn't
followed: attach it ('entire live list' shows it first).

` + streamingAbout + `
Status goes to stderr before claude starts and after it exits (a summary per
session); while claude runs it goes to .entire/tmp/stream.log, never into
Claude's terminal. Claude exiting closes the stream; stopping entire live
otherwise leaves it open, and the next run resumes it without loss.
`

// attachAbout describes `entire live attach`.
const attachAbout = `attach streams a Claude session that is already open (or was), and its
subagents: its history from the first line, then what it writes, until
Ctrl-C. The reference is claude:<session-id>, as 'entire live list' prints it;
the session must have run in this checkout (its root or a folder inside it).
A subagent streams with its root session: attach the root.

` + streamingAbout + `
Status goes to stderr. Ctrl-C stops streaming and leaves the stream open (an
attached session has no end signal, so it is never closed): the next attach,
or 'entire live claude -- --resume <id>', resumes it without loss.
`

// listAbout describes `entire live list`.
const listAbout = `list prints this checkout's Claude sessions, newest first, one per line: the
reference to attach (claude:<session-id>), the folder it ran in (relative to
the checkout root), its last write, its transcript's size, and whether it
has a live stream in this checkout (stream open or stream closed). It reads
Claude's transcripts and .entire/tmp/streaming.json only: it needs no login
and changes nothing.
`

// newFlagSet is a command's flag set; -h prints its synopsis, about and
// flags.
func newFlagSet(name, synopsis, about string, errout io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(errout)
	flags.Usage = func() {
		fmt.Fprintf(errout, "Usage: %s\n\n%s\nFlags:\n", synopsis, about)
		flags.PrintDefaults()
	}
	return flags
}

// defaults is what flags.PrintDefaults prints.
func defaults(flags *flag.FlagSet) string {
	var b strings.Builder
	flags.SetOutput(&b)
	flags.PrintDefaults()
	return b.String()
}

// localOptions are the flags of every command: where the checkout and
// Claude's home are.
type localOptions struct{ cwd, home string }

func (o *localOptions) define(flags *flag.FlagSet) {
	flags.StringVar(&o.cwd, "cwd", ".", "a `DIR` in the checkout (its git root is the checkout)")
	flags.StringVar(&o.home, "claude-config-dir", os.Getenv("CLAUDE_CONFIG_DIR"), "Claude home `DIR` (default $CLAUDE_CONFIG_DIR, then ~/.claude; Entire filters CLAUDE_CONFIG_DIR unless ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR)")
}

// streamOptions are the flags of the commands that stream (claude, attach).
type streamOptions struct {
	localOptions

	context, entire, api, repoID, viewer string
}

func (o *streamOptions) define(flags *flag.FlagSet) {
	o.localOptions.define(flags)
	flags.StringVar(&o.context, "context", "", "entire CLI login context `NAME` (default: the active one)")
	flags.StringVar(&o.entire, "entire", "entire", "the entire CLI `BIN` that gives the token ('entire auth token') and the repo target ('entire repo view --json')")
	flags.StringVar(&o.api, "api", "", "entire-api base `URL` instead of the repo's cell, for a local entire-api (e.g. http://localhost:8082)")
	flags.StringVar(&o.repoID, "repo-id", "", "repo `ULID` instead of the resolved one; with --api as well, 'entire repo view' is not run")
	flags.StringVar(&o.viewer, "viewer", "", "a live viewer `URL` printed with each session's ID")
}

// usage is the command's help: the synopsis, then each command's
// description and flags, as its flag set prints them.
func usage() string {
	claude := claudeFlags(&claudeOptions{}, io.Discard)
	attach := attachFlags(&streamOptions{}, io.Discard)
	list := listFlags(&localOptions{}, io.Discard)
	return `Usage: ` + claudeUsage + `
         run Claude in this terminal and stream its session
       ` + attachUsage + `
         stream a session that is already open, until Ctrl-C
       ` + listUsage + `
         this checkout's Claude sessions, as claude:<session-id>
       entire live agent-help [--json]

External command: install the entire-live binary with Entire's plugin
installer (or put it on PATH).

` + claudeAbout + `
Flags of entire live claude:
` + defaults(claude) + `
` + attachAbout + `
Flags of entire live attach:
` + defaults(attach) + `
` + listAbout + `
Flags of entire live list:
` + defaults(list)
}

// ExitCodeError carries the exit code of the claude process `entire live
// claude` ran, so the command exits with it. It is never 0.
type ExitCodeError struct{ Code int }

func (e *ExitCodeError) Error() string { return fmt.Sprintf("claude exited with status %d", e.Code) }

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
		}{"live", "user-owned", usage()}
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

// checkoutAndHome resolves the checkout (git's root of --cwd) and Claude's
// home.
func checkoutAndHome(ctx context.Context, o localOptions) (*gitCheckout, string, error) {
	project, err := resolveCheckout(ctx, o.cwd)
	if err != nil {
		return nil, "", fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := claudeHome(o.home)
	if err != nil {
		return nil, "", err
	}
	return project, home, nil
}

// streaming is what claude and attach stream with: the stream client and
// the starter that prints each session's link.
type streaming struct {
	client    *livestream.Client
	starter   *linkStarter
	statePath string
}

// startStreaming prepares the state directory (kept out of git), checks
// the credentials, and opens the stream client on the state file. The
// caller closes the client.
func startStreaming(ctx context.Context, o streamOptions, project *gitCheckout, status *statusWriter) (*streaming, error) {
	if err := ensureStateDir(project.Repo); err != nil {
		return nil, err
	}
	if err := project.ensureExcluded(ctx, streamState, excludeRule, "# Live stream state (entire-live)"); err != nil {
		return nil, fmt.Errorf("keep %s out of git: %w", stateDir, err)
	}
	var opts []entireapi.Option
	if o.api != "" {
		opts = append(opts, entireapi.WithAPIURL(o.api))
	}
	if o.repoID != "" {
		opts = append(opts, entireapi.WithRepoID(o.repoID))
	}
	creds := entireapi.New(o.entire, o.context, project.Repo, opts...)
	apiURL, repoID, err := checkCredentials(ctx, creds, status)
	if err != nil {
		return nil, err
	}
	if apiURL != "" {
		status.printf("streaming Claude sessions of %s to %s (repo %s); content is NOT redacted", project.Repo, apiURL, repoID)
	}
	statePath := filepath.Join(project.Repo, streamState)
	client := livestream.NewClient(livestream.Config{
		Credentials: creds,
		StatePath:   statePath,
		Report:      status.line,
	})
	if err := client.Err(); err != nil {
		client.Close()
		if errors.Is(err, livestream.ErrStateLocked) {
			return nil, fmt.Errorf("start the live stream: %w; stop the other 'entire live claude' or 'entire live attach' of this checkout first", err)
		}
		return nil, fmt.Errorf("start the live stream: %w", err)
	}
	starter := &linkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{CLIVersion: cliVersion(ctx, creds, status.line)}),
		link:    func(id string) { status.line(liveLink(id, o.viewer, apiURL, repoID)) },
	}
	return &streaming{client: client, starter: starter, statePath: statePath}, nil
}
