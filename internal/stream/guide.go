package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/entireio/cli/cmd/entire/cli/interactive"
	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

const (
	agentGuideCmd = "agent-guide"
	initAgentsCmd = "init-agents"
)

// agentGuideAbout describes `entire stream agent-guide` in its -h.
const agentGuideAbout = `Prints entire stream's guide for coding agents: check teammates' live
sessions (entire stream list --live --touching) before editing a file.
Writes nothing; entire stream init-agents puts it in this repository's
AGENTS.md and CLAUDE.md.
`

// initAgentsAbout describes `entire stream init-agents` in its -h.
const initAgentsAbout = `Puts entire stream's guide for coding agents in this repository: writes it
to ` + agentguide.GuideFile + ` and adds a short block pointing to it to
AGENTS.md and CLAUDE.md at the repository's root (creating them when
missing), between <!-- entire-stream:begin --> and <!-- entire-stream:end -->.
Claude Code, Codex, OpenCode, Cursor, Droid and Pi read those files, so their agents
check teammates' live sessions before editing. Nothing else in the files
changes (other tools' blocks included), and no agent's settings are
touched. Running it again updates the block and the guide; --remove takes
them out. Commit the files to share the guide with your team.

With --pi it also writes a Pi extension to ` + agentguide.PiExtensionFile + `,
which Pi loads when started at the repository's root: before Pi edits or
writes a file it runs entire stream list --live --touching on it and, if a
teammate's live session edited it, asks you whether Pi goes ahead (Pi reads
AGENTS.md but doesn't run the checks itself). This is the one agent file
init-agents writes, and only when asked. It refuses to replace a file there
that isn't its own. --remove deletes it too (with or without --pi).
`

// runAgentGuide is `entire stream agent-guide`: the guide, as text.
func runAgentGuide(args []string, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(agentGuideCmd, "entire stream "+agentGuideCmd, agentGuideAbout, errout)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", agentGuideCmd, err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if _, err := io.WriteString(out, agentguide.Guide); err != nil {
		return fmt.Errorf("write guide: %w", err)
	}
	return nil
}

// runInitAgents is `entire stream init-agents [--pi] [--remove]`, in the checkout
// containing the working directory.
func runInitAgents(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(initAgentsCmd, "entire stream "+initAgentsCmd+" [--pi] [--remove]", initAgentsAbout, errout)
	remove := flags.Bool("remove", false, "take the guide, its blocks and the Pi extension out instead")
	withPi := flags.Bool("pi", false, "also write the Pi extension that checks live sessions before Pi edits a file")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", initAgentsCmd, err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("working directory: %w", err)
	}
	checkout, err := agentrun.ResolveCheckout(ctx, cwd)
	if err != nil {
		return err
	}
	links, err := gitLinks(ctx, checkout.Repo)
	if err != nil {
		return err
	}
	apply := agentguide.Install
	if *remove {
		apply = agentguide.Remove
	}
	changes, err := apply(checkout.Repo, agentguide.Options{GitLinks: links, Pi: *withPi})
	for _, c := range changes {
		fmt.Fprintf(out, "%s %s\n", c.What, c.Path)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", initAgentsCmd, err)
	}
	// The opt-in that lets agents stream their own session is this clone's,
	// in its own git config, never in a file a repository could carry, and a
	// person's: an agent running init-agents (a prompt injection's) installs
	// the guide but doesn't opt in. Taking it back needs no person.
	optChanged := false
	if *remove || personRuns(in) {
		if optChanged, err = agentrun.OptIn(ctx, checkout.Repo, !*remove); err != nil {
			return fmt.Errorf("%s: %w", initAgentsCmd, err)
		}
	} else if !agentrun.OptedIn(ctx, checkout.Repo) {
		fmt.Fprintf(out, "not setting %s: an agent runs this, and agents can't opt a clone in to streaming their own session; run `entire stream init-agents` yourself, in a terminal\n", agentrun.OptInKey)
	}
	if optChanged {
		fmt.Fprintf(out, "%s %s in this clone's git config: agents %s stream their own session here\n", map[bool]string{false: "set", true: "unset"}[*remove], agentrun.OptInKey, map[bool]string{false: "may", true: "may no longer"}[*remove])
	}
	if len(changes) == 0 && !optChanged {
		fmt.Fprintln(out, "nothing to change: the guide is already", map[bool]string{false: "in place", true: "out"}[*remove])
	}
	return nil
}

// personRuns reports whether a person runs this command: stdin a terminal
// and no agent runs it (each agent command tells its own, RunByAgent). It
// is a variable for tests, which have no terminal.
var personRuns = func(in io.Reader) bool {
	for _, runBy := range []func(func(string) string) bool{claude.RunByAgent, codex.RunByAgent, opencode.RunByAgent, pi.RunByAgent} {
		if runBy(os.Getenv) {
			return false
		}
	}
	return interactive.IsTerminalReader(in)
}

// gitLinks are the instruction files git's index records as symbolic links
// (mode 120000). A checkout with core.symlinks=false (Git for Windows'
// default) holds such a link as a regular file with its target in it:
// init-agents must not append the block to it.
func gitLinks(ctx context.Context, repo string) (map[string]bool, error) {
	out, err := exec.CommandContext(ctx, "git", "-C", repo, "ls-files", "-s", "--", "AGENTS.md", "CLAUDE.md").Output() //nolint:gosec // fixed executable and arguments; repo is git's own toplevel
	if err != nil {
		return nil, fmt.Errorf("%s: read git's index: %w", initAgentsCmd, err)
	}
	links := map[string]bool{}
	for _, l := range strings.Split(string(out), "\n") {
		meta, name, ok := strings.Cut(l, "\t") // "<mode> <object> <stage>\t<path>"
		if ok && strings.HasPrefix(meta, "120000 ") {
			links[name] = true
		}
	}
	return links, nil
}
