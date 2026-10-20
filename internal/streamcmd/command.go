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
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/entireio/entire-stream/internal/claudehooks"
	"github.com/entireio/entire-stream/internal/streamobserver"
)

const installAction = "install"

const usage = `Usage: entire stream [--cwd DIR] [--server URL] [--install-hooks] [--pi-agent-dir DIR] [--pi-session-dir DIR] [claude|pi [AGENT ARGS...]]
       entire stream hooks install|uninstall [--cwd DIR]
       entire stream list [--cwd DIR] [--claude-config-dir DIR]
       entire stream codex:<thread-id> [--server URL] [--plain]

External command: install the entire-stream binary on PATH or with Entire's
plugin installer. No checkpoint integration or 'entire enable' is required.

On first use, offer to install local Claude hooks and a Pi extension. Use
--install-hooks to consent non-interactively. Hooks live in
.claude/settings.local.json and the extension in .pi/extensions/entire-stream/;
shared settings, other extensions and checkpoint hooks are untouched. Local git
exclusions keep both uncommitted.

Start the ACP debug server first. 'entire stream claude' (or 'pi') runs the
observer in the background and the agent in this terminal, opted in; the
remaining arguments go to the agent, and the observer stops when it exits.
Plain 'entire stream' prints an ENTIRE_STREAM export instead: set it in a
second terminal at the checkout root and start Claude or Pi normally. Only opted-in processes are observed. Nothing can prompt or control
Claude or Pi. --pi-agent-dir selects Pi's agent directory (default
$PI_CODING_AGENT_DIR, then ~/.pi/agent); --pi-session-dir names Pi's custom
session directory, if Pi is configured with one. --server defaults to
$ENTIRE_STREAM_SERVER, then http://127.0.0.1:8787/acp.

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
		// decision, context injection, or raw hook data to Claude's stdout/stderr;
		// the only output is a SessionStart's systemMessage with the live link.
		_ = streamobserver.HandleHook(ctx, in, out, os.Getenv(streamobserver.Env)) //nolint:errcheck // Observer failures must never affect Claude hook decisions or output.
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
	server := flags.String("server", firstNonEmpty(os.Getenv("ENTIRE_STREAM_SERVER"), defaultServer), "Local ACP debug endpoint ($ENTIRE_STREAM_SERVER)")
	home := flags.String("claude-config-dir", os.Getenv("CLAUDE_CONFIG_DIR"), "Claude home (default ~/.claude)")
	install := flags.Bool("install-hooks", false, "Consent to installing local observer hooks before starting")
	piDir := flags.String("pi-agent-dir", os.Getenv("PI_CODING_AGENT_DIR"), "Pi agent directory (default ~/.pi/agent)")
	piSessions := flags.String("pi-session-dir", "", "Pi's custom session directory, if Pi is configured with one")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse stream flags: %w", err)
	}
	agent := flags.Args()
	if len(agent) > 0 && (action != "run" || !isLaunchAgent(agent[0])) {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	project, err := claudehooks.Resolve(ctx, *cwd)
	if err != nil {
		return fmt.Errorf("resolve stream checkout: %w", err)
	}
	if action != "run" {
		if err := changeHooks(ctx, project, action == installAction, errout); err != nil {
			return fmt.Errorf("change stream hooks: %w", err)
		}
		if action == installAction {
			fmt.Fprintln(out, "Observer hooks installed in .claude/settings.local.json and .pi/extensions/entire-stream/ (locally ignored). Start Claude or Pi with the opt-in value from 'entire stream'.")
		} else {
			fmt.Fprintln(out, "Observer hooks and the Pi extension removed. Other settings, hooks, extensions and the local ignore rules were retained.")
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
	if *piDir, err = piAgentDir(*piDir, *piSessions != ""); err != nil {
		return fmt.Errorf("resolve Pi agent directory: %w", err)
	}
	if *piSessions != "" {
		if *piSessions, err = piPath(*piSessions); err != nil {
			return fmt.Errorf("resolve Pi session directory: %w", err)
		}
	}
	installed, err := project.Installed(ctx)
	if err != nil {
		return fmt.Errorf("inspect stream hook installation: %w", err)
	}
	if !installed && !*install {
		if !interactive {
			return errors.New("observer hooks are not installed; run 'entire stream hooks install' or pass --install-hooks")
		}
		fmt.Fprintln(errout, "Install read-only observer hooks into .claude/settings.local.json and a Pi extension into .pi/extensions/entire-stream/? Existing hooks and extensions are preserved; local git exclusions will be added. [y/N]")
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
		if err := changeHooks(ctx, project, true, errout); err != nil {
			return fmt.Errorf("install stream hooks: %w", err)
		}
	} else if *piDir != "" {
		// Installed before Pi support, or by an older binary: note it only.
		if ok, err := project.PiInstalled(ctx); err == nil && !ok {
			fmt.Fprintln(errout, "Pi extension missing or outdated; run 'entire stream hooks install' to stream Pi.")
		}
	}
	fmt.Fprintln(errout, "Local read-only observer: transcript content is UNREDACTED. Only run the debug server while needed.")
	if *piDir == "" {
		fmt.Fprintln(errout, "Pi is not observed: ~/.pi/agent does not exist. Start Pi once, then restart this observer (or pass --pi-agent-dir).")
	}
	if len(agent) > 0 {
		cfg := streamobserver.Config{Repo: project.Repo, ClaudeHome: *home, PiHome: *piDir, PiSessionDir: *piSessions, Server: *server}
		return runAgent(ctx, cfg, agent, errout)
	}
	// Leave Ctrl-C/SIGTERM at their normal process-exit behavior during consent.
	// Only the long-lived observer needs graceful signal-driven cancellation.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := streamobserver.Run(ctx, streamobserver.Config{
		Repo: project.Repo, ClaudeHome: *home, PiHome: *piDir, PiSessionDir: *piSessions, Server: *server,
		Ready: func(endpoint string) {
			fmt.Fprintf(out, "In another terminal at %q, set:\n\n  export ENTIRE_STREAM='%s'\n\nThen start Claude or Pi normally (using the same config directories).\nStop this observer with Ctrl-C. Unset ENTIRE_STREAM to opt out.\n", project.Repo, endpoint)
		},
		Report: func(message string) { fmt.Fprintln(errout, message) },
	}); err != nil {
		return fmt.Errorf("run stream observer: %w", err)
	}
	return nil
}

// changeHooks installs or removes the Claude hooks, then the Pi extension
// best-effort: a Pi failure (a symlinked .pi, say) is only a warning, so
// Claude streaming still works.
func changeHooks(ctx context.Context, project *claudehooks.Project, install bool, errout io.Writer) error {
	if _, err := project.Change(ctx, install); err != nil {
		return err //nolint:wrapcheck // callers add context
	}
	if _, err := project.ChangePi(ctx, install); err != nil {
		fmt.Fprintf(errout, "Warning: Pi extension not changed: %v. Claude hooks are unaffected.\n", err)
	}
	if install {
		warnHookPath(errout)
	}
	return nil
}

// warnHookPath warns when the hooks' command, "entire stream hook", cannot
// run: Claude's hooks resolve entire, which runs entire-stream from PATH.
// Without it the hooks print only the entire CLI's "Usage:".
func warnHookPath(errout io.Writer) {
	for _, c := range [][2]string{{"entire", "install the Entire CLI"}, {"entire-stream", "run go install ./cmd/entire-stream in the entire-stream repo"}} {
		if _, err := exec.LookPath(c[0]); err != nil {
			fmt.Fprintf(errout, "Warning: %s is not on PATH, so the Claude hooks will fail (with a bare \"Usage:\"); %s.\n", c[0], c[1])
		}
	}
}

// piAgentDir resolves Pi's agent directory. The default (~/.pi/agent, used
// when neither it nor a session directory was given) is "" when it doesn't
// exist: watching its nearest existing ancestor ($HOME) would wake the
// observer on every dotfile write.
func piAgentDir(dir string, sessionDir bool) (string, error) {
	explicit := dir != "" || sessionDir
	if dir == "" {
		dir = "~/.pi/agent"
	}
	dir, err := piPath(dir)
	if err != nil {
		return "", err
	}
	if explicit {
		return dir, nil
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) { //nolint:gosec // the default under the user's home, only checked for existence
		return "", nil
	}
	return dir, nil
}

// piPath makes a Pi directory absolute, expanding a leading ~ as Pi does.
func piPath(path string) (string, error) {
	if rest, ok := strings.CutPrefix(path, "~"); ok && (rest == "" || strings.HasPrefix(rest, "/")) {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		path = userHome + rest
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("make absolute: %w", err)
	}
	return abs, nil
}
