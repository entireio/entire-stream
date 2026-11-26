package stream

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
)

const checkEditCmd = "check-edit"

// checkEditAbout describes `entire stream check-edit` in its -h.
const checkEditAbout = `Checks an edit an agent is about to make against teammates' live sessions:
the hook init-agents --claude and --codex install, and the plugin
init-agents --opencode installs, run it before each file edit, with the
hook's JSON on its standard input. When another live session edited the
file, the edit pauses. Claude Code in its terminal asks you, every time
until an edit of the file has run in the session. Codex, OpenCode and a
headless Claude Code (claude -p, the Agent SDK: CLAUDE_CODE_ENTRYPOINT)
are stopped once per file, session on it and agent session, and told to
tell you; every later try goes through (calls sent with the paused one
too: it never blocks). If the check can't run, or gives no answer in 5
seconds, the edit goes ahead. A shell command (a Bash or shell tool) is
checked by the files it names to write (redirections, tee, sed -i, cp,
mv, rm and the like), best effort: what a script or program it runs
writes isn't seen, and a command writing nothing it can tell goes ahead
without a lookup; the files named in an interpreter's inline script
(python3 - <<EOF, node -e) are candidates too. After a shell command, the
files it actually changed (git status, size and time, noted before it ran
when other live sessions are on the repository) are checked: the agent,
and the user where its interface shows hook messages, is told of one
another live session is editing.
`

// claudeEntrypointEnv is how Claude Code tells its hooks how it runs
// (agentguide.ClaudeHeadless).
const claudeEntrypointEnv = "CLAUDE_CODE_ENTRYPOINT"

// checkEditWait bounds the whole check: past it, the edit goes ahead
// (OpenCode never times out a plugin, and an agent waits on its hook).
var checkEditWait = agentguide.CheckEditBudget

// maxHookInput bounds the hook's input check-edit reads (a Write carries
// the whole file): past it, the edit goes ahead unchecked.
const maxHookInput = 16 << 20

// runCheckEdit is `entire stream check-edit --agent claude|codex|opencode`.
// It answers on its standard output only to pause an edit (or, for Claude
// Code, once per session, to note that the check couldn't run), and exits
// 0 whatever the check gives: a check that broke never blocks an edit.
func runCheckEdit(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(checkEditCmd, "entire stream "+checkEditCmd+" --agent "+strings.Join(agentguide.HookAgents, "|"), checkEditAbout, errout)
	var o agentrun.Options
	o.Define(flags)
	agent := flags.String("agent", "", "the agent whose hook runs it: "+strings.Join(agentguide.HookAgents, ", "))
	entrypoint := flags.String("entrypoint", "", "Claude Code's CLAUDE_CODE_ENTRYPOINT, as its hook's shell expands it (entire doesn't pass the variable to plugins); default: the variable")
	var parentCodex string
	flags.StringVar(&parentCodex, "parent-codex", "", "the Codex session that started this agent (CODEX_THREAD_ID, as the hook's shell expands it); default: the variable")
	refresh := flags.Bool(agentrun.RefreshLiveFlag, false, "refresh the live-session cache of the checkout named after it (check-edit starts it in the background) and exit")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", checkEditCmd, err)
	}
	if *refresh {
		if flags.NArg() != 1 {
			return fmt.Errorf("--%s takes the checkout's folder", agentrun.RefreshLiveFlag)
		}
		return agentrun.RefreshLive(ctx, o, flags.Arg(0))
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if !slices.Contains(agentguide.HookAgents, *agent) {
		return fmt.Errorf("--agent must be one of %s", strings.Join(agentguide.HookAgents, ", "))
	}
	o.Family = claude.SessionFamily // the only agent whose subagents stream on their own
	ctx, cancel := context.WithTimeout(ctx, checkEditWait)
	defer cancel()
	given := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { given[f.Name] = true })
	// Run directly, not through entire (which passes none of these on).
	if !given["entrypoint"] {
		*entrypoint = os.Getenv(claudeEntrypointEnv)
	}
	if !given["parent-codex"] {
		parentCodex = os.Getenv("CODEX_THREAD_ID")
	}
	answer := checkEditRecovered(ctx, o, *agent, *entrypoint, parentCodex, in)
	if len(answer) == 0 {
		return nil
	}
	if _, err := out.Write(answer); err != nil {
		return fmt.Errorf("write the hook's answer: %w", err)
	}
	return nil
}

// checkEditFunc is checkEdit (a variable for tests).
var checkEditFunc = checkEdit

// checkEditRecovered is checkEditFunc's answer, or none when it panics: a
// panic would exit 2, which Claude Code and Codex take as a blocking hook
// error, and a check that broke never blocks an edit.
func checkEditRecovered(ctx context.Context, o agentrun.Options, agent, entrypoint, parentCodex string, in io.Reader) (answer []byte) {
	defer func() {
		if recover() != nil {
			answer = nil
		}
	}()
	return checkEditFunc(ctx, o, agent, entrypoint, parentCodex, in)
}

// checkEdit is check-edit's answer to the hook's input in: a pause, a note,
// a warning after a shell command, or nothing (the edit goes ahead).
// parentCodex is the Codex session that may have started this agent, as
// Claude Code's hook passes it (--parent-codex, else the variable when run
// directly).
func checkEdit(ctx context.Context, o agentrun.Options, agent, entrypoint, parentCodex string, in io.Reader) (answer []byte) {
	input, err := readWithin(ctx, in)
	if err != nil {
		return nil // nothing to name a session by, for a note
	}
	edit, err := agentguide.ParseEdit(input)
	if err != nil {
		return nil
	}
	var parents []string
	if edit.ShellTool || len(edit.Paths) > 0 {
		if agent == agentguide.Codex {
			edit.SessionID = codexSession(ctx, edit)
		}
		o.Self, parents = parentsOwn(ctx, agent, parentCodex, edit, o.Self)
	}
	after := edit.HookEvent == agentguide.PostToolUse
	call := agentrun.ShellCall{Agent: agent, SessionID: edit.SessionID, Cwd: edit.Cwd, CallID: edit.CallID, Parents: parents}
	if edit.ShellTool && after {
		// What the command changed: told to the agent (and the user).
		defer func() {
			if told := shellAfter(ctx, o, call); told != nil && answer == nil {
				answer = told
			}
		}()
	}
	if edit.ShellTool && !after {
		// Noted before it runs, unless it is denied (an ask may be allowed).
		defer func() {
			if !bytes.Contains(answer, []byte(`"permissionDecision":"deny"`)) {
				_ = agentrun.ShellBefore(ctx, o, call) //nolint:errcheck // nothing noted: nothing told after
			}
		}()
	}
	if len(edit.Paths) == 0 {
		return nil // nothing it writes can be told: no lookup (a shell command's read)
	}
	// Interactive Claude Code asks until an edit ran; the others, and a
	// headless Claude Code (where an ask is a denial), pause once.
	ask := agent == agentguide.Claude && !agentguide.ClaudeHeadless(entrypoint)
	stage := agentrun.EditPauseOnce
	switch {
	case after && agent != agentguide.Claude:
		return nil // only Claude Code remembers its edits after they ran
	case agent == agentguide.Claude && after:
		stage = agentrun.EditRan
	case ask:
		stage = agentrun.EditAsk
	}
	overlaps, err := agentrun.CheckEdit(ctx, o, agentrun.EditCheck{
		Agent: agent, SessionID: edit.SessionID, Cwd: edit.Cwd, Paths: edit.Paths, Stage: stage,
		CallID: edit.CallID, Candidate: edit.Script, Parents: parents,
	})
	if err != nil && stage == agentrun.EditRan {
		return nil // after the edit: nothing to note
	}
	if err != nil {
		// The note is remembered with a context of its own: the check's may
		// be what ran out.
		noteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if agent != agentguide.Claude || !agentrun.FirstNote(noteCtx, agent, edit.SessionID, edit.Cwd) {
			return nil
		}
		why := err.Error()
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			why = fmt.Sprintf("no answer in %v", checkEditWait)
		}
		note, _ := agentguide.NoteAnswer(agent, why) //nolint:errcheck // nil: no note
		return note
	}
	if len(overlaps) == 0 {
		return nil
	}
	shown := shownOverlaps(overlaps)
	pause, err := agentguide.PauseAnswer(ask, agentguide.EditReason(ask, edit, shown))
	if err != nil {
		return nil
	}
	return pause
}

// shellAfter is the warning after a shell command that changed files
// other live sessions edited, or nil.
func shellAfter(ctx context.Context, o agentrun.Options, call agentrun.ShellCall) []byte {
	told, err := agentrun.ShellAfter(ctx, o, call)
	if err != nil || len(told) == 0 {
		return nil
	}
	w, err := agentguide.AfterAnswer(agentguide.AfterWarning(shownOverlaps(told)))
	if err != nil {
		return nil
	}
	return w
}

// shownOverlaps is overlaps as agentguide words them.
func shownOverlaps(overlaps []agentrun.EditOverlap) []agentguide.Overlap {
	shown := make([]agentguide.Overlap, len(overlaps))
	for i, ov := range overlaps {
		shown[i].File = ov.File
		for _, s := range ov.Sessions {
			t := agentguide.Teammate{Agent: s.Agent, Task: s.FirstPrompt, You: s.You}
			if s.Owner != nil {
				t.Owner = s.Owner.Label
				if s.Owner.Login != nil && *s.Owner.Login != "" {
					t.Owner = *s.Owner.Login
				}
			}
			shown[i].Sessions = append(shown[i].Sessions, t)
		}
	}
	return shown
}

// readWithin reads in, up to maxHookInput bytes, until ctx is done.
func readWithin(ctx context.Context, in io.Reader) ([]byte, error) {
	type read struct {
		data []byte
		err  error
	}
	done := make(chan read, 1)
	go func() {
		data, err := io.ReadAll(io.LimitReader(in, maxHookInput+1))
		done <- read{data, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			return nil, fmt.Errorf("read the hook's input: %w", r.err)
		}
		if len(r.data) > maxHookInput {
			return nil, fmt.Errorf("the hook's input is over %d bytes", maxHookInput)
		}
		return r.data, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("read the hook's input: %w", ctx.Err())
	}
}

// codexSession is a Codex hook's session as its checks go by: a
// sub-agent's hook gives its own thread ID, and its session is the one that
// spawned it (which streams), looked up in the Codex home its
// transcript_path is in. Its own family is then the session's (own):
// CODEX_THREAD_ID isn't read.
func codexSession(ctx context.Context, edit agentguide.Edit) string {
	return codex.Root(ctx, codex.Home(edit.TranscriptPath), edit.SessionID, edit.TranscriptPath)
}

// parentsOwn is what the hook's parents add to its own sessions: a Codex that
// started it (a claude -p worker of Codex's, an OpenCode), as Self (its
// top session); a Claude Code that started an OpenCode (the plugin's
// parent_claude), as a family of its own. Each only while a process of
// that agent runs above this one (agentAncestors): an inherited ID can
// outlive its agent. Codex's own hooks pass no parent: they run in its
// shared app-server daemon, whose environment is its starter's, so a Codex
// started by Claude Code may be paused once about that session.
func parentsOwn(ctx context.Context, agent, parentCodex string, edit agentguide.Edit, self agentrun.AgentSelf) (agentrun.AgentSelf, []string) {
	pc, pl := cmp.Or(parentCodex, edit.ParentCodex), edit.ParentClaude
	if agent == agentguide.Codex {
		pc, pl = "", ""
	}
	if agent == agentguide.Claude {
		pl = ""
	}
	if pc == "" && pl == "" {
		return self, nil
	}
	above := agentAncestors(ctx, agentguide.Codex, agentguide.Claude)
	var parents []string
	if pc != "" && above[agentguide.Codex] {
		self = codex.AgentSelf(codex.Root(ctx, codex.Home(""), pc, ""))
	}
	if pl != "" && above[agentguide.Claude] {
		parents = append(parents, pl)
	}
	return self, parents
}
