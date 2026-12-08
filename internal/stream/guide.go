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

Teammates' agents compare what each live session is working on now (its
session intent) only if their agents record one, which Entire's
"session_intent" setting asks for. init-agents says when it is off here.
With --intent it turns it on in ` + agentguide.SettingsFile + `, Entire's
shared settings (not an agent's): it changes only that key, and never
creates the file (run entire enable first). Commit it to share it.
--remove leaves the setting as it is.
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
func runInitAgents(ctx context.Context, args []string, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(initAgentsCmd, "entire stream "+initAgentsCmd+" [--pi] [--intent] [--remove]", initAgentsAbout, errout)
	remove := flags.Bool("remove", false, "take the guide, its blocks and the Pi extension out instead")
	withPi := flags.Bool("pi", false, "also write the Pi extension that checks live sessions before Pi edits a file")
	withIntent := flags.Bool("intent", false, "also turn on session_intent in "+agentguide.SettingsFile+", so agents record what they are working on")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", initAgentsCmd, err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if *remove && *withIntent {
		return errors.New("--intent and --remove don't go together: --remove leaves session_intent as it is")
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
	if err == nil && *withIntent {
		var c agentguide.Change
		if c, err = agentguide.TurnOnIntent(checkout.Repo); c != (agentguide.Change{}) {
			changes = append(changes, c)
		}
	}
	for _, c := range changes {
		fmt.Fprintf(out, "%s %s\n", c.What, c.Path)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", initAgentsCmd, err)
	}
	if len(changes) == 0 {
		fmt.Fprintln(out, "nothing to change: the guide is already", map[bool]string{false: "in place", true: "out"}[*remove])
	}
	if !*remove {
		noteIntent(checkout.Repo, errout)
	}
	return nil
}

// noteIntent tells the user, on errout, when the repository's agents record
// no session intent, so teammates see only how their sessions began. A
// settings file it can't read is noted, never an error: the guide is in
// place either way.
func noteIntent(repo string, errout io.Writer) {
	state, err := agentguide.ReadIntent(repo)
	switch {
	case err != nil:
		fmt.Fprintf(errout, "note: couldn't tell whether session_intent is on: %v\n", err)
	case state == agentguide.IntentNoSettings:
		fmt.Fprintln(errout, "note: Entire isn't set up in this repository (no "+agentguide.SettingsFile+"), so its agents record no session intent and teammates see only their first prompts; run entire enable, then entire stream "+initAgentsCmd+" --intent")
	case state == agentguide.IntentOff:
		fmt.Fprintln(errout, "note: session_intent is off here, so teammates see your agents' first prompts, not what they are working on now; entire stream "+initAgentsCmd+" --intent turns it on in "+agentguide.SettingsFile+" (commit it to share)")
	case state == agentguide.IntentOffLocally:
		fmt.Fprintln(errout, "note: your .entire/settings.local.json turns session_intent off, so your agents record no session intent; remove \"session_intent\": false there")
	}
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
