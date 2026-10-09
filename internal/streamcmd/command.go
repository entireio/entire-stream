// Package streamcmd implements the external entire-stream command. No CLI SDK
// or changes to the Entire executable are required.
package streamcmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/entireio/entire-stream/internal/claudehooks"
	"github.com/entireio/entire-stream/internal/streamobserver"
)

const installAction = "install"

const usage = `Usage: entire stream [--cwd DIR] [--server URL] [--install-hooks]
       entire stream hooks install|uninstall [--cwd DIR]
       entire stream list [--cwd DIR] [--claude-config-dir DIR]
       entire stream codex:<thread-id> [--server URL] [--plain]

External command: install the entire-stream binary on PATH or with Entire's
plugin installer. No checkpoint integration or 'entire enable' is required.

On first use, offer to install local Claude hooks. Use --install-hooks to consent
non-interactively. Hooks live in .claude/settings.local.json; shared settings and
checkpoint hooks are untouched. A local git exclusion keeps the file uncommitted.

Start the ACP debug server first. The observer prints an ENTIRE_STREAM export;
set it in a second terminal at the checkout root and start Claude normally.
Only opted-in processes are observed. Nothing can prompt or control Claude.

Content is UNREDACTED; only localhost endpoints are accepted. No automatic
reconnect yet. --claude-config-dir selects a custom Claude home; when invoking
via Entire, forward CLAUDE_CONFIG_DIR with ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR
or use the flag (Entire otherwise filters that environment variable).

list shows Claude transcripts of the checkout and Codex threads loaded in the
shared Codex app-server daemon, with the supported action for each. It is
read-only: it installs no hooks and starts no capture.

codex:<thread-id> streams that Codex thread and the subagents it spawned:
their history, then new content, until stopped (Ctrl-C, or [q]/[s] on the
status screen), with a status screen (--plain prints lines instead). It needs
no Claude installation, hooks or ENTIRE_STREAM. --server defaults to
$ENTIRE_STREAM_SERVER, then http://127.0.0.1:8787/acp. Observation is
passive: the Codex clients keep control of prompts and approvals.
`

// Run is the CLI entry point, with injectable I/O for first-use consent tests.
// Consent reads synchronously from caller-owned input; context cancellation is
// checked around that read, not used to interrupt arbitrary io.Reader values.
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer, interactive bool) error {
	if len(args) > 0 && args[0] == "hook" {
		// All observer failures are nonblocking. In particular, never print a
		// decision, context injection, or raw hook data to Claude's stdout/stderr.
		_ = streamobserver.HandleHook(ctx, in, os.Getenv(streamobserver.Env)) //nolint:errcheck // Observer failures must never affect Claude hook decisions or output.
		return nil
	}
	if len(args) > 0 && args[0] == "agent-help" {
		if len(args) > 1 && args[len(args)-1] == "--json" {
			if err := json.NewEncoder(out).Encode(map[string]any{"name": "stream", "audience": "user-owned", "help": usage}); err != nil {
				return fmt.Errorf("write agent help: %w", err)
			}
			return nil
		}
		if _, err := io.WriteString(out, usage); err != nil {
			return fmt.Errorf("write help: %w", err)
		}
		return nil
	}
	if len(args) > 0 {
		// Codex attachment and listing never enter Claude configuration.
		switch {
		case args[0] == "list":
			return runList(ctx, args[1:], out, errout)
		case strings.HasPrefix(args[0], "codex:"):
			return runCodex(ctx, args[0], args[1:], errout)
		case strings.HasPrefix(args[0], "claude:"):
			return errors.New("attaching a Claude session by ID is not supported; run 'entire stream' and follow its opt-in instructions")
		}
	}
	action := "run"
	if len(args) > 0 && args[0] == "hooks" {
		if len(args) < 2 || (args[1] != installAction && args[1] != "uninstall") {
			return errors.New("usage: entire stream hooks install|uninstall [--cwd DIR]")
		}
		action = args[1]
		args = args[2:]
	}
	flags := flag.NewFlagSet("entire stream", flag.ContinueOnError)
	flags.SetOutput(errout)
	flags.Usage = func() { fmt.Fprint(errout, usage); fmt.Fprintln(errout, "\nOptions:"); flags.PrintDefaults() }
	cwd := flags.String("cwd", ".", "Checkout to observe / configure")
	server := flags.String("server", "http://127.0.0.1:8787/acp", "Local ACP debug endpoint")
	home := flags.String("claude-config-dir", os.Getenv("CLAUDE_CONFIG_DIR"), "Claude home (default ~/.claude)")
	install := flags.Bool("install-hooks", false, "Consent to installing local observer hooks before starting")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse stream flags: %w", err)
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	project, err := claudehooks.Resolve(ctx, *cwd)
	if err != nil {
		return fmt.Errorf("resolve stream checkout: %w", err)
	}
	if action != "run" {
		if _, err := project.Change(ctx, action == installAction); err != nil {
			return fmt.Errorf("change stream hooks: %w", err)
		}
		if action == installAction {
			fmt.Fprintln(out, "Observer hooks installed in .claude/settings.local.json (locally ignored). Start Claude with the opt-in value from 'entire stream'.")
		} else {
			fmt.Fprintln(out, "Observer hooks removed. Other settings, hooks and the local ignore rule were retained.")
		}
		return nil
	}
	if *home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("resolve user home: %w", err)
		}
		*home = filepath.Join(userHome, ".claude")
	}
	*home, err = filepath.Abs(*home)
	if err != nil {
		return fmt.Errorf("resolve Claude home: %w", err)
	}
	installed, err := project.Installed(ctx)
	if err != nil {
		return fmt.Errorf("inspect stream hook installation: %w", err)
	}
	if !installed && !*install {
		if !interactive {
			return errors.New("observer hooks are not installed; run 'entire stream hooks install' or pass --install-hooks")
		}
		fmt.Fprintln(errout, "Install read-only observer hooks into .claude/settings.local.json? Existing hooks will be preserved; a local git exclusion will be added. [y/N]")
		answer, err := confirm(ctx, in)
		if err != nil {
			return err
		}
		switch strings.ToLower(strings.TrimSpace(answer)) {
		case "y", "yes":
		default:
			return errors.New("hook installation declined; nothing changed")
		}
		*install = true
	}
	if *install {
		if _, err := project.Change(ctx, true); err != nil {
			return fmt.Errorf("install stream hooks: %w", err)
		}
	}
	fmt.Fprintln(errout, "Local read-only observer: transcript content is UNREDACTED. Only run the debug server while needed.")
	// Leave Ctrl-C/SIGTERM at their normal process-exit behavior during consent.
	// Only the long-lived observer needs graceful signal-driven cancellation.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := streamobserver.Run(ctx, streamobserver.Config{
		Repo: project.Repo, ClaudeHome: *home, Server: *server,
		Ready: func(endpoint string) {
			fmt.Fprintf(out, "In another terminal at %q, set:\n\n  export ENTIRE_STREAM='%s'\n\nThen start Claude normally (using the same Claude config directory).\nStop this observer with Ctrl-C. Unset ENTIRE_STREAM to opt out.\n", project.Repo, endpoint)
		},
		Report: func(message string) { fmt.Fprintln(errout, message) },
	}); err != nil {
		return fmt.Errorf("run stream observer: %w", err)
	}
	return nil
}
