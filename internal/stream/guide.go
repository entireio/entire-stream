package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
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
Claude Code, Codex, Cursor, Droid and Pi read those files, so their agents
check teammates' live sessions before editing. Nothing else in the files
changes (other tools' blocks included), and no agent's settings are
touched. Running it again updates the block and the guide; --remove takes
them out. Commit the files to share the guide with your team.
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

// runInitAgents is `entire stream init-agents [--remove]`, in the checkout
// containing the working directory.
func runInitAgents(ctx context.Context, args []string, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(initAgentsCmd, "entire stream "+initAgentsCmd+" [--remove]", initAgentsAbout, errout)
	remove := flags.Bool("remove", false, "take the guide and its blocks out instead")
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
	apply := agentguide.Install
	if *remove {
		apply = agentguide.Remove
	}
	changes, err := apply(checkout.Repo)
	for _, c := range changes {
		fmt.Fprintf(out, "%s %s\n", c.What, c.Path)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", initAgentsCmd, err)
	}
	if len(changes) == 0 {
		fmt.Fprintln(out, "nothing to change: the guide is already", map[bool]string{false: "in place", true: "out"}[*remove])
	}
	return nil
}
