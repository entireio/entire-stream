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
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/claudehooks"
	"github.com/entireio/entire-stream/internal/streamobserver"
)

const usage = `Usage: entire stream [--cwd DIR] [--server URL] [--install-hooks]
       entire stream hooks install|uninstall [--cwd DIR]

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
`

// Run is the CLI entry point, with injectable I/O for first-use consent tests.
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer, interactive bool) error {
	if len(args) > 0 && args[0] == "hook" {
		// All observer failures are nonblocking. In particular, never print a
		// decision, context injection, or raw hook data to Claude's stdout/stderr.
		_ = streamobserver.HandleHook(ctx, in, os.Getenv(streamobserver.Env))
		return nil
	}
	if len(args) > 0 && args[0] == "agent-help" {
		if len(args) > 1 && args[len(args)-1] == "--json" {
			return json.NewEncoder(out).Encode(map[string]any{"name": "stream", "audience": "user-owned", "help": usage})
		}
		_, err := io.WriteString(out, usage)
		return err
	}
	action := "run"
	if len(args) > 0 && args[0] == "hooks" {
		if len(args) < 2 || (args[1] != "install" && args[1] != "uninstall") {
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
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	project, err := claudehooks.Resolve(ctx, *cwd)
	if err != nil {
		return err
	}
	if action != "run" {
		if _, err := project.Change(ctx, action == "install"); err != nil {
			return err
		}
		if action == "install" {
			fmt.Fprintln(out, "Observer hooks installed in .claude/settings.local.json (locally ignored). Start Claude with the opt-in value from 'entire stream'.")
		} else {
			fmt.Fprintln(out, "Observer hooks removed. Other settings, hooks and the local ignore rule were retained.")
		}
		return nil
	}
	if *home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		*home = filepath.Join(userHome, ".claude")
	}
	*home, err = filepath.Abs(*home)
	if err != nil {
		return err
	}
	installed, err := project.Installed(ctx)
	if err != nil {
		return err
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
			return err
		}
	}
	fmt.Fprintln(errout, "Local read-only observer: transcript content is UNREDACTED. Only run the debug server while needed.")
	return streamobserver.Run(ctx, streamobserver.Config{
		Repo: project.Repo, ClaudeHome: *home, Server: *server,
		Ready: func(endpoint string) {
			fmt.Fprintf(out, "In another terminal at %q, set:\n\n  export ENTIRE_STREAM='%s'\n\nThen start Claude normally (using the same Claude config directory).\nStop this observer with Ctrl-C. Unset ENTIRE_STREAM to opt out.\n", project.Repo, endpoint)
		},
		Report: func(message string) { fmt.Fprintln(errout, message) },
	})
}
