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
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/entireio/entire-stream/internal/claude"
)

// claudeAbout describes `entire live claude`, in `entire live agent-help`
// and in `entire live claude -h`.
const claudeAbout = `claude streams this checkout's Claude Code sessions, and their subagents, to
entire-api's live sessions (entire.io shows them live, read-only), then runs
claude with the arguments after -- in this terminal, opted in through
` + claude.Env + `, and exits with claude's exit code. It needs an 'entire login'
and a repo onboarded to Entire (a GitHub origin remote). On first use it
offers to install the local hooks into .claude/settings.local.json (or pass
--install-hooks). Content is NOT redacted yet: use it only in local or
trusted environments.

Status goes to stderr before claude starts and after it exits (a summary per
session); while claude runs it goes to .entire/tmp/stream.log, never into
Claude's terminal. Stream state is kept in .entire/tmp/ (kept out of git).
Stopping or restarting never closes a stream: the next run resumes it without
loss. Only Claude's SessionEnd closes it; resuming an ended session
(-- --resume ID) starts a new stream.
`

// usage is the command's help: the synopsis, what `entire live claude` does
// and its flags, as its flag set prints them.
func usage() string {
	var flags strings.Builder
	set := claudeFlags(&claudeOptions{}, &flags)
	set.PrintDefaults()
	return `Usage: entire live claude [flags] [-- claude-args...]
       entire live hooks install|uninstall [--cwd DIR]
       entire live agent-help [--json]

External command: install the entire-live binary with Entire's plugin
installer (or put it on PATH). Claude's hooks run 'entire live hook', so the
installed entire-live must be this build.

` + claudeAbout + `
Flags of entire live claude:
` + flags.String() + `
hooks install|uninstall adds or removes only the live stream's hooks ('entire
live hook') in .claude/settings.local.json, keeping every other setting and
hook (the ACP prototype's included), and keeps the file out of git through
.git/info/exclude.
`
}

const installAction = "install"

// ExitCodeError carries the exit code of the claude process `entire live
// claude` ran, so the command exits with it. It is never 0.
type ExitCodeError struct{ Code int }

func (e *ExitCodeError) Error() string { return fmt.Sprintf("claude exited with status %d", e.Code) }

// Run is the command's entry point, with injectable I/O for tests.
// interactive says whether in is a terminal, for the hook consent prompt.
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer, interactive bool) error {
	if len(args) == 0 {
		fmt.Fprint(errout, usage())
		return errors.New("missing subcommand")
	}
	switch args[0] {
	case "hook":
		hook(ctx, in, os.Getenv(claude.Env))
		return nil
	case "agent-help":
		return agentHelp(args[1:], out)
	case "-h", "-help", "--help", "help":
		fmt.Fprint(out, usage())
		return nil
	case "claude":
		return runClaude(ctx, args[1:], in, out, errout, interactive)
	case "hooks":
		return runHooks(ctx, args[1:], out, errout)
	}
	fmt.Fprint(errout, usage())
	return fmt.Errorf("unknown subcommand %q", args[0])
}

// hook is `entire live hook`, Claude's hook callback. It reads only
// claude.Env (ENTIRE_LIVE, never the ACP prototype's ENTIRE_STREAM) and
// sends only to a live stream receiver (a value whose path is
// claude.HookPath). Without env it returns without reading in. It never prints and
// never fails: observing must never change Claude's hook decisions or
// output.
func hook(ctx context.Context, in io.Reader, env string) {
	if u, err := url.Parse(env); err != nil || env == "" || u.Path != claude.HookPath {
		return
	}
	_ = claude.HandleHook(ctx, in, env) //nolint:errcheck // never affect Claude's hook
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

// runHooks is `entire live hooks install|uninstall [--cwd DIR]`.
func runHooks(ctx context.Context, args []string, out, errout io.Writer) error {
	if len(args) < 1 || (args[0] != installAction && args[0] != "uninstall") {
		return errors.New("usage: entire live hooks install|uninstall [--cwd DIR]")
	}
	install := args[0] == installAction
	flags := flag.NewFlagSet("entire live hooks "+args[0], flag.ContinueOnError)
	flags.SetOutput(errout)
	cwd := flags.String("cwd", ".", "checkout `DIR` to configure")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse hooks flags: %w", err)
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	checkout, err := claude.ResolveCheckout(ctx, *cwd)
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	if _, err := checkout.ChangeHooks(ctx, install); err != nil {
		return fmt.Errorf("change live stream hooks: %w", err)
	}
	if install {
		fmt.Fprintf(out, "Live stream hooks ('%s') installed in %s (locally ignored). Run 'entire live claude' to stream.\n", claude.HookCommand, claude.SettingsPath)
	} else {
		fmt.Fprintf(out, "Live stream hooks removed from %s. Other settings, hooks and the local ignore rule were kept.\n", claude.SettingsPath)
	}
	return nil
}
