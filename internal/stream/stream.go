// Package stream is entire stream, the Entire external command that
// streams Claude Code, Pi, Factory AI Droid, Cursor, Codex and OpenCode
// sessions to entire-api's live sessions. Each agent's command is its own
// package (claude, pi, droid, cursor, codex, opencode), on what they share
// (agentrun); this one is the root command, list, which gathers every
// agent's sessions, and version.
package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/entireio/cli/cmd/entire/cli/interactive"
	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
	"github.com/spf13/cobra"
)

// ExitCodeError carries the exit code of the agent an agent command ran, so
// the command exits with it.
type ExitCodeError = agentrun.ExitCodeError

// Run is the command's entry point, with injectable I/O for tests.
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	args, err := expandRef(args)
	if err != nil {
		return err
	}
	root := newRootCmd(in, out, errout)
	root.SetArgs(args)
	return root.ExecuteContext(ctx) //nolint:wrapcheck // the subcommand's own error, as main reports it
}

// rootAbout is entire stream's help text, before its commands.
const rootAbout = `Stream Claude Code, Pi, Droid, Cursor, Codex and OpenCode sessions to Entire, live.

entire stream <agent>:<session-id> [flags] [-- agent-args…] resumes a session
'entire stream list' shows and streams it, as the agent's command does:
  claude:<id>  is  entire stream claude -- --resume <id>  (droid:, cursor: the same)
  pi:<id>      is  entire stream pi -- --session <id>  (opencode: the same)
  codex:<id>   is  entire stream codex -- resume <id>`

// refuseClaudeThroughAnOlderCLI refuses `entire stream claude` with no claude
// arguments (none after --) that Claude Code's shell tool runs through an
// Entire CLI that dropped Claude's marker from the plugin's environment
// (before cli/1913): with no marker it would launch a claude inside Claude's
// tool, which fails. It is: the CLI's version set (run through it), no
// marker, stdin not a terminal (no person typing it) and a claude above.
func refuseClaudeThroughAnOlderCLI(cmd *cobra.Command, args []string) error {
	if cmd.Name() != claude.Name || asksHelp(args) || slices.Contains(args, "--") || os.Getenv(agentrun.OwnEnv) != "" {
		return nil
	}
	cli := os.Getenv("ENTIRE_CLI_VERSION")
	if cli == "" || os.Getenv(claude.MarkerEnv) != "" || interactive.IsTerminalReader(cmd.InOrStdin()) {
		return nil
	}
	if agentrun.AncestorPID(cmd.Context(), func(args string) bool { return agentrun.RunsProgram(args, claude.Name) }) == 0 {
		return nil
	}
	return fmt.Errorf("`entire stream claude` is run by Claude Code, but this Entire CLI (%s) doesn't pass on which session: update the Entire CLI to stream it, or quit Claude Code and resume the session streaming, `entire stream claude:<session id>` (`entire stream list` shows it)", cli)
}

// The groups of entire stream's commands in its help.
const (
	agentsGroup = "agents"
	otherGroup  = "other"
)

// newRootCmd is entire stream: it does nothing itself, so cobra lists its
// subcommands. Each subcommand parses its own arguments (flags, -h and
// what follows --), so cobra passes them through untouched.
func newRootCmd(in io.Reader, out, errout io.Writer) *cobra.Command {
	root := &cobra.Command{
		Use:         "stream",
		Annotations: map[string]string{cobra.CommandDisplayNameAnnotation: "entire stream"},
		Short:       "Stream Claude Code, Pi, Droid, Cursor, Codex and OpenCode sessions to Entire, live",
		Long:        rootAbout,
		// main prints the error; an agent's exit code is not a usage error.
		SilenceErrors:     true,
		SilenceUsage:      true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
	}
	root.SetIn(in)
	root.SetOut(out)
	root.SetErr(errout)
	// The agents' commands, then the rest (help included).
	root.AddGroup(
		&cobra.Group{ID: agentsGroup, Title: "Run an agent here and stream its session:"},
		&cobra.Group{ID: otherGroup, Title: "Other commands:"},
	)
	root.SetHelpCommandGroupID(otherGroup)
	// The commands that launch an agent keep testers on the
	// latest release (temporary, see selfupdate).
	selfUpdate := func(cmd *cobra.Command, args []string) {
		if !asksHelp(args) { // -h runs nothing
			agentrun.SelfUpdate(cmd.Context(), errout)
		}
	}
	for _, cmd := range []*cobra.Command{
		claude.Command(in, out, errout),
		pi.Command(in, out, errout),
		droid.Command(in, out, errout),
		cursor.Command(in, out, errout),
		codex.Command(in, out, errout),
		opencode.Command(in, out, errout),
	} {
		cmd.GroupID = agentsGroup
		cmd.PreRunE = func(cmd *cobra.Command, args []string) error {
			if err := refuseClaudeThroughAnOlderCLI(cmd, args); err != nil {
				return err
			}
			selfUpdate(cmd, args)
			return nil
		}
		root.AddCommand(cmd)
	}
	for _, cmd := range []*cobra.Command{
		agentrun.Command("list", "List this checkout's sessions", func(ctx context.Context, args []string) error {
			return runList(ctx, args, out, errout)
		}),
		agentrun.Command(versionCmd, "Print this build's version", func(_ context.Context, args []string) error {
			return runVersion(args, out, errout)
		}),
		agentrun.Command(agentGuideCmd, "Print the guide for coding agents: check live sessions before editing", func(_ context.Context, args []string) error {
			return runAgentGuide(args, out, errout)
		}),
		agentrun.Command(initAgentsCmd, "Put that guide in this repository's AGENTS.md and CLAUDE.md (--pi: and a Pi extension)", func(ctx context.Context, args []string) error {
			return runInitAgents(ctx, args, out, errout)
		}),
	} {
		cmd.GroupID = otherGroup
		root.AddCommand(cmd)
	}
	agentHelpCmd := agentrun.Command("agent-help", "Help for agents, as text or --json", func(_ context.Context, args []string) error {
		asJSON := slices.Contains(args, "--json")
		args = slices.DeleteFunc(slices.Clone(args), func(a string) bool { return a == "--json" })
		if len(args) == 1 && (isHelp(args[0]) || args[0] == "help") {
			args = nil // agent-help's own help is the whole help
		}
		help, err := fullHelp(args)
		if err != nil {
			return err
		}
		return agentHelp(asJSON, help, out)
	})
	agentHelpCmd.Hidden = true
	root.AddCommand(agentHelpCmd)
	return root
}

// isHelp is whether a is a help flag, as the flag package reads it.
func isHelp(a string) bool { return a == "-h" || a == "-help" || a == "--help" || a == "--h" }

// asksHelp is whether a command's arguments ask for its -h: a help flag
// before "--" (what follows goes to the agent).
func asksHelp(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if isHelp(a) {
			return true
		}
	}
	return false
}

// fullHelp is what agent-help prints: for no command, the agents' guide
// (when to use entire stream), then entire stream's list of commands
// followed by each listed command's own help (its usage, flags and
// examples), so an agent learns how to call them; for a command, that
// command's help.
func fullHelp(args []string) (string, error) {
	var help bytes.Buffer
	root := newRootCmd(strings.NewReader(""), &help, &help) // the help, written to help
	if len(args) > 0 {
		cmd, rest, err := root.Find(args)
		if err != nil || cmd == root || len(rest) > 0 || cmd.Hidden {
			return "", fmt.Errorf("agent-help: unknown command %q: see entire stream agent-help", strings.Join(args, " "))
		}
		cmd.HelpFunc()(cmd, nil)
		return help.String(), nil
	}
	fmt.Fprintf(&help, "When to use:\n\n%s\n", agentguide.Guide)
	root.InitDefaultHelpCmd() // as entire stream -h shows them
	root.InitDefaultHelpFlag()
	if err := root.Help(); err != nil {
		return "", fmt.Errorf("write help: %w", err)
	}
	for _, group := range []string{agentsGroup, otherGroup} { // as the list
		for _, cmd := range root.Commands() {
			if cmd.GroupID != group || !cmd.IsAvailableCommand() || cmd.Name() == "help" {
				continue
			}
			fmt.Fprintf(&help, "\n## entire stream %s\n\n", cmd.Name())
			cmd.HelpFunc()(cmd, nil)
		}
	}
	return help.String(), nil
}

// agentHelp is entire stream agent-help: help as text, or asJSON as the
// plugin's JSON help.
func agentHelp(asJSON bool, help string, out io.Writer) error {
	if asJSON {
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
