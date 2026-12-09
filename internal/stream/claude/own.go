package claude

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Claude's environment in the commands it runs.
const (
	claudeCodeEnv  = "CLAUDECODE"             // "1": Claude Code runs this command
	claudeIDEnv    = "CLAUDE_CODE_SESSION_ID" // its session (it follows /clear)
	claudeOwnUsage = "update Claude Code, or quit it and run `entire stream claude -- --resume <session-id>`"
)

// ownSession is the session of the Claude that runs this command, when
// Claude runs it (CLAUDECODE=1) with no claude arguments: asked to stream
// its own session. ok is false for any other run.
func ownSession(ctx context.Context, o claudeOptions, getenv func(string) string) (own agentrun.Own, ok bool, err error) {
	if getenv(claudeCodeEnv) != "1" || len(o.args) > 0 {
		return agentrun.Own{}, false, nil
	}
	if runtime.GOOS == "windows" {
		return agentrun.Own{}, true, errors.New("streaming the Claude session it runs in isn't supported on Windows yet: quit claude and run `entire stream claude:<session-id>`")
	}
	// No claude above this command: the marker is a stale one, left in a
	// terminal's environment (tmux or a shell started from Claude), and a
	// person typed it: a launch, as ever.
	pid := agentrun.AncestorPID(ctx, runsClaude)
	if pid == 0 {
		return agentrun.Own{}, false, nil
	}
	id := getenv(claudeIDEnv)
	if id == "" {
		return agentrun.Own{}, true, fmt.Errorf("claude didn't say which session this is (no %s): %s", claudeIDEnv, claudeOwnUsage)
	}
	return agentrun.Own{SessionID: id, AgentPID: pid}, true, nil
}

// runsClaude also recognizes the native Mac worker. ps prints its path
// without quotes, including the space in Application Support.
func runsClaude(args string) bool {
	if agentrun.RunsProgram(args, claudeBinName) {
		return true
	}
	if runtime.GOOS != "darwin" {
		return false
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return false
	}
	prefix := filepath.Join(home, "Library/Application Support/Claude") + "/"
	rel, ok := strings.CutPrefix(args, prefix)
	if !ok {
		return false
	}
	exe, _, _ := strings.Cut(rel, " ")
	if exe == "claude-code-fixed/a/claude.app/Contents/MacOS/claude" {
		return true
	}
	matched, err := filepath.Match("claude-code/*/*/claude.app/Contents/MacOS/claude", exe)
	return err == nil && matched
}

// cliVersionEnv is set by the Entire CLI for the plugins it runs: its
// version.
const cliVersionEnv = "ENTIRE_CLI_VERSION"

// refuseThroughAnOlderCLI refuses `entire stream claude` with no claude
// arguments that Claude runs through an Entire CLI that dropped its marker
// from the plugin's environment (before cli/1913): with no marker it would
// launch a claude inside Claude's tool, which fails. It is: the CLI's
// version set (run through it), no marker, and a claude above.
func refuseThroughAnOlderCLI(ctx context.Context, o claudeOptions, getenv func(string) string) error {
	cli := getenv(cliVersionEnv)
	if len(o.args) > 0 || cli == "" || getenv(claudeCodeEnv) != "" {
		return nil
	}
	if agentrun.AncestorPID(ctx, runsClaude) == 0 {
		return nil
	}
	return fmt.Errorf("`entire stream claude` is run by Claude Code, but this Entire CLI (%s) doesn't pass on which session: update the Entire CLI to stream it, or quit Claude Code and resume the session streaming, `entire stream claude:<session id>` (`entire stream list` shows it)", cli)
}

// streamOwn hands Claude's own session (ownSession) to a background run.
func streamOwn(ctx context.Context, o claudeOptions, own agentrun.Own, out io.Writer) error {
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	if err := checkWindow(home, own); err != nil {
		return err
	}
	return agentrun.StreamOwn(ctx, agentrun.OwnConfig{
		Own: own, Agent: "Claude", Program: claudeBinName,
		Args: append([]string{Name}, o.Args()...),
		Repo: project.Repo, Out: out, Keep: []string{claudeHomeEnv},
	})
}

// checkWindow checks own against Claude Code's record of its window: there
// must be one (Claude Code writes it from its start; an older one writes
// none, and then nothing tells whether the session is attended), the window
// must run that session, and be one someone types into in a terminal, not
// `claude -p`, the SDK or a background agent, which run unattended (a prompt
// injection there would stream the session with no one to see it).
func checkWindow(home string, own agentrun.Own) error {
	rec, ok, err := agent.ReadWindowRecord(home, own.AgentPID)
	if err != nil {
		return fmt.Errorf("the record of Claude's window: %w: %s", err, claudeOwnUsage)
	}
	if !ok {
		return fmt.Errorf("this Claude Code doesn't record which session claude (pid %d) runs, nor whether someone types into it: %s", own.AgentPID, claudeOwnUsage)
	}
	if rec.SessionID == "" {
		return fmt.Errorf("claude (pid %d) window record has no session ID: %s", own.AgentPID, claudeOwnUsage)
	}
	if rec.SessionID != own.SessionID {
		return fmt.Errorf("claude (pid %d) runs session %s, not %s, which this command was given: %s", own.AgentPID, rec.SessionID, own.SessionID, claudeOwnUsage)
	}
	if !rec.Interactive() {
		return fmt.Errorf("only a Claude Code session you are typing into can stream itself; this one runs unattended (%s, %s): start it with `entire stream claude` instead", rec.Kind, rec.Entrypoint)
	}
	return nil
}

// runOwn is the background run streamOwn starts: it streams session
// own.SessionID until the Claude process own.AgentPID exits, then closes
// it. Every failure before the stream starts goes back to streamOwn
// (OwnReady).
func runOwn(ctx context.Context, o claudeOptions, own agentrun.Own, errout io.Writer) error {
	fail := func(err error) error {
		agentrun.OwnReady("", err)
		return err
	}
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return fail(err)
	}
	// Again here, as anything can set ENTIRE_STREAM_OWN: the opt-in, and
	// Claude's record of the window it names.
	if err := agentrun.RequireOptIn(ctx, project.Repo, "Claude", claudeBinName, own.SessionID); err != nil {
		return fail(err)
	}
	if err := checkWindow(home, own); err != nil {
		return fail(err)
	}
	status := agentrun.NewStatus(errout, "Claude", claudeBinName, "")
	cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line}
	session, err := agent.Locate(cfg, own.SessionID)
	if err != nil {
		return fail(fmt.Errorf("the Claude session to stream: %w", err))
	}
	s, err := agentrun.StartOwnStreaming(ctx, o.Options, project, own, status, "entire stream "+claudeBinName+" (asked by Claude)", func() error { return checkWindow(home, own) })
	if err != nil {
		return fail(err)
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, claudeBinName, session.ID)
	if err != nil {
		return fail(err)
	}
	agentrun.OwnReady(s.Link(session.ID), nil)
	// Claude's /clear moves its window on to another session: this one then
	// ends, as it does when Claude quits.
	still := func() bool {
		return checkWindow(home, own) == nil
	}
	err = agentrun.FollowOwn(ctx, own, status, logPath, still, func(ctx context.Context, end <-chan struct{}) error {
		if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
			return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
		}
		return nil
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// errNoOwn: not a run for the agent's own session.
var errNoOwn = errors.New("not run by claude for its own session")

// ownRun is the run Run makes when Claude runs it for its own session or
// when StreamOwn started it; errNoOwn when it is neither.
func ownRun(ctx context.Context, o claudeOptions, out, errout io.Writer) error {
	if ok, err := agentrun.HandedOff(ctx, func(own agentrun.Own) error { return runOwn(ctx, o, own, errout) }); ok {
		return err
	}
	if err := refuseThroughAnOlderCLI(ctx, o, os.Getenv); err != nil {
		return err
	}
	own, ok, err := ownSession(ctx, o, os.Getenv)
	if !ok {
		return errNoOwn
	}
	if err != nil {
		return err
	}
	return streamOwn(ctx, o, own, out)
}
