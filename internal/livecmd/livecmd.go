// Package livecmd is `entire live`, the Entire external command that streams
// Claude Code sessions to entire-api's live sessions: it parses flags, builds
// the live stream's layers (claude, sessionsource, livestream, entireapi) and
// connects them. It has nothing to do with the ACP prototype (`entire
// stream`).
package livecmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// claudeAbout describes `entire live claude`, in `entire live agent-help`
// and in `entire live claude -h`.
const claudeAbout = `claude streams this checkout's Claude Code sessions, and their subagents, to
entire-api's live sessions (entire.io shows them live, read-only), then runs
claude with the arguments after -- in this terminal, as a new session
(--session-id), and exits with claude's exit code. It needs an 'entire login'
and a repo onboarded to Entire (a GitHub origin remote). It installs no
hooks (--install-hooks is ignored). Content is NOT redacted yet: use it only
in local or trusted environments.

Status goes to stderr before claude starts and after it exits (a summary per
session); while claude runs it goes to .entire/tmp/stream.log, never into
Claude's terminal. Stream state is kept in .entire/tmp/ (kept out of git).
Stopping or restarting never closes a stream: the next run resumes it without
loss. Claude exiting closes it.
`

// usage is the command's help: the synopsis, what `entire live claude` does
// and its flags, as its flag set prints them.
func usage() string {
	var flags strings.Builder
	set := claudeFlags(&claudeOptions{}, &flags)
	set.PrintDefaults()
	return `Usage: entire live claude [flags] [-- claude-args...]
       entire live agent-help [--json]

External command: install the entire-live binary with Entire's plugin
installer (or put it on PATH).

` + claudeAbout + `
Flags of entire live claude:
` + flags.String() + ``
}

// ExitCodeError carries the exit code of the claude process `entire live
// claude` ran, so the command exits with it. It is never 0.
type ExitCodeError struct{ Code int }

func (e *ExitCodeError) Error() string { return fmt.Sprintf("claude exited with status %d", e.Code) }

// Run is the command's entry point, with injectable I/O for tests.
// interactive says whether in is a terminal (unused since hooks are gone).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer, _ bool) error {
	if len(args) == 0 {
		fmt.Fprint(errout, usage())
		return errors.New("missing subcommand")
	}
	switch args[0] {
	case "hook":
		// Hooks an earlier build installed run it: it reads nothing and
		// succeeds, so they never fail Claude.
		return nil
	case "agent-help":
		return agentHelp(args[1:], out)
	case "-h", "-help", "--help", "help":
		fmt.Fprint(out, usage())
		return nil
	case "claude":
		return runClaude(ctx, args[1:], in, out, errout)
	case "hooks":
		return errors.New("entire live no longer installs hooks: remove its 'entire live hook' entries from .claude/settings.local.json by hand")
	}
	fmt.Fprint(errout, usage())
	return fmt.Errorf("unknown subcommand %q", args[0])
}

func agentHelp(args []string, out io.Writer) error {
	if len(args) > 0 && args[len(args)-1] == "--json" {
		if err := json.NewEncoder(out).Encode(map[string]any{"name": "live", "audience": "user-owned", "help": usage()}); err != nil {
			return fmt.Errorf("write agent help: %w", err)
		}
		return nil
	}
	if _, err := io.WriteString(out, usage()); err != nil {
		return fmt.Errorf("write help: %w", err)
	}
	return nil
}
