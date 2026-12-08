package opencode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	agent "github.com/entireio/entire-stream/internal/opencode"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// OpenCode's environment in the commands it runs.
const (
	openCodeEnv     = "OPENCODE"            // "1": OpenCode runs this command
	openCodeIDEnv   = "OPENCODE_SESSION_ID" // its session (OpenCode 2)
	openCodeOwnHelp = "quit OpenCode and run `entire stream opencode -- --session <session-id>`"
	// openCodeBinEnv hands the background run the opencode that runs the
	// session (ownOpenCode).
	openCodeBinEnv = "ENTIRE_STREAM_OPENCODE_BIN"
)

// Marker is how OpenCode says it runs a command.
var Marker = agentrun.Marker{Name: "OpenCode", Command: Name, Env: openCodeEnv, Value: "1", Program: openCodeBinName}

// errNoOwn: not a run for the agent's own session.
var errNoOwn = errors.New("not run by opencode for its own session")

// ownRun is the run Run makes when OpenCode runs it for its own session
// (OPENCODE=1, no opencode arguments) or when StreamOwn started it;
// errNoOwn when it is neither.
func ownRun(ctx context.Context, o openCodeOptions, out, errout io.Writer) error {
	if ok, err := agentrun.HandedOff(ctx, func(own agentrun.Own) error { return runOwn(ctx, o, own, errout) }); ok {
		return err
	}
	if os.Getenv(openCodeEnv) != "1" || len(o.args) > 0 {
		return errNoOwn
	}
	id := os.Getenv(openCodeIDEnv)
	if id == "" {
		return errors.New("OpenCode 1 doesn't say which session runs this command: update OpenCode, or " + openCodeOwnHelp)
	}
	// The opt-in first: nothing is written or run in a clone that didn't.
	if err := agentrun.RequireOptInHere(ctx, agent.AgentName, openCodeBinName, id); err != nil {
		return err
	}
	bin := ownOpenCode(ctx)
	project, cfg, _, err := openCodeSetup(ctx, bin, io.Discard)
	if err != nil {
		return err
	}
	session, err := agent.Locate(ctx, cfg, id)
	if err != nil {
		return fmt.Errorf("the OpenCode session to stream: %w", err)
	}
	pid, err := openCodeWindow(ctx, session.Dir)
	if err != nil {
		return fmt.Errorf("the OpenCode window of session %s: %w: %s", id, err, openCodeOwnHelp)
	}
	if err := checkWindow(ctx, pid); err != nil {
		return err
	}
	return agentrun.StreamOwn(ctx, agentrun.OwnConfig{
		Own: agentrun.Own{SessionID: id, AgentPID: pid}, Agent: agent.AgentName, Program: openCodeBinName,
		Args: append([]string{openCodeBinName}, o.Args()...),
		Repo: project.Repo, Out: out, Env: []string{openCodeBinEnv + "=" + cfg.Bin},
	})
}

// ownOpenCode is the opencode whose session runs this command: the
// executable of the nearest ancestor running opencode (OpenCode's service,
// or its window when it has none), which may not be the opencode on PATH
// (an OpenCode 1 on PATH, OpenCode 2 installed elsewhere, both reading one
// database OpenCode 2 changed); "" (opencode on PATH) when there is none.
func ownOpenCode(ctx context.Context) string {
	pid := agentrun.AncestorPID(ctx, func(args string) bool { return agentrun.RunsProgram(args, openCodeBinName) })
	if pid == 0 {
		return ""
	}
	exe, err := agentrun.ProcessExe(ctx, pid)
	if err != nil || strings.TrimSuffix(filepath.Base(exe), ".exe") != openCodeBinName {
		return "" // node or bun running opencode's script: the one on PATH
	}
	return exe
}

// handedOpenCode is the opencode ownRun handed the background run, when it
// is one: an absolute path to an executable file named opencode, as
// ownOpenCode finds; "" (the one on PATH) for anything else.
func handedOpenCode(bin string) string {
	if !filepath.IsAbs(bin) || strings.TrimSuffix(filepath.Base(bin), ".exe") != openCodeBinName {
		return ""
	}
	info, err := os.Stat(bin) //nolint:gosec // an absolute path to opencode (checked above), only stat'd
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		return ""
	}
	return bin
}

// openCodeWindow is the OpenCode window whose session this command runs
// in: OpenCode runs its commands under its server (opencode serve), which
// the window that started it runs, as its child, or which outlives the
// window that started it. So the window is the nearest ancestor running
// opencode but its server when it works in dir, else the one such process
// working in dir.
func openCodeWindow(ctx context.Context, dir string) (int, error) {
	// The ancestor counts only when it works in dir: a shared server
	// started by one window runs the commands of other windows' sessions.
	if pid := agentrun.AncestorPID(ctx, isOpenCodeWindow); pid != 0 {
		if cwd, err := agentrun.ProcessDir(ctx, pid); err == nil && agentrun.Resolved(cwd) == agentrun.Resolved(dir) {
			return pid, nil
		}
	}
	return agentrun.WindowPID(ctx, isOpenCodeWindow, dir)
}

// isOpenCodeWindow reports whether command line args is an OpenCode window:
// opencode, but not its server (serve).
func isOpenCodeWindow(args string) bool {
	return agentrun.RunsProgram(args, openCodeBinName) && !slices.Contains(strings.Fields(args), "serve")
}

// openCodeRun is OpenCode's subcommand that runs it with a message, unattended.
const openCodeRun = "run"

// checkWindow refuses pid as the window of a session that streams itself
// unless it is an OpenCode window someone types into: not `opencode run`
// (OpenCode run with a message, which nobody watches).
func checkWindow(ctx context.Context, pid int) error {
	args, err := agentrun.ProcessArgs(ctx, pid)
	if err != nil {
		return fmt.Errorf("can't read the OpenCode window's command line (pid %d): %w", pid, err)
	}
	if !isOpenCodeWindow(args) {
		return fmt.Errorf("process %d isn't an OpenCode window: %s", pid, openCodeOwnHelp)
	}
	if words, _ := agentrun.ProgramArgs(args, openCodeBinName); agentrun.FirstOperand(words, openCode2Args.valued()) == openCodeRun {
		return errors.New("only an OpenCode session you are typing into can stream itself; this one runs unattended (`opencode run`): start it with `entire stream opencode` instead")
	}
	return nil
}

// runOwn is the background run ownRun starts: it streams OpenCode session
// own.SessionID until the OpenCode window own.AgentPID exits, then closes
// it. Every failure before the stream starts goes back to ownRun
// (OwnReady).
func runOwn(ctx context.Context, o openCodeOptions, own agentrun.Own, errout io.Writer) error {
	fail := func(err error) error {
		agentrun.OwnReady("", err)
		return err
	}
	// Again here, as anything can set ENTIRE_STREAM_OWN, and first: the
	// handed opencode is run, and the checkout written to, only in a clone
	// that opted in, for a window someone types into.
	if err := agentrun.RequireOptInHere(ctx, agent.AgentName, openCodeBinName, own.SessionID); err != nil {
		return fail(err)
	}
	if err := checkWindow(ctx, own.AgentPID); err != nil {
		return fail(err)
	}
	bin := handedOpenCode(os.Getenv(openCodeBinEnv))
	_ = os.Unsetenv(openCodeBinEnv) // it can't fail for a valid name
	project, cfg, status, err := openCodeSetup(ctx, bin, errout)
	if err != nil {
		return fail(err)
	}
	session, err := agent.Locate(ctx, cfg, own.SessionID)
	if err != nil {
		return fail(fmt.Errorf("the OpenCode session to stream: %w", err))
	}
	s, err := agentrun.StartStreaming(ctx, o.Options, project, session.ID, status, "entire stream "+openCodeBinName+" (asked by OpenCode)")
	if err != nil {
		return fail(err)
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, openCodeBinName, session.ID)
	if err != nil {
		return fail(err)
	}
	agentrun.OwnReady(s.Link(session.ID), nil)
	err = agentrun.FollowOwn(ctx, own, status, logPath, nil, func(ctx context.Context, end <-chan struct{}) error {
		if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
			return fmt.Errorf("follow OpenCode session %s: %w", session.ID, err)
		}
		return nil
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// openCodeSetup is the checkout, the OpenCode config and the status a run
// on this checkout uses, set up as Run does (the state kept out of git, the
// session logs' folder checked), with bin as opencode ("": the one on
// PATH); status lines go to errout.
func openCodeSetup(ctx context.Context, bin string, errout io.Writer) (*agentrun.Checkout, agent.Config, *agentrun.Status, error) {
	if bin == "" {
		var err error
		if bin, err = findOpenCode(); err != nil {
			return nil, agent.Config{}, nil, err
		}
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return nil, agent.Config{}, nil, fmt.Errorf("resolve checkout: %w", err)
	}
	if err := project.ExcludeState(ctx); err != nil {
		return nil, agent.Config{}, nil, err
	}
	if err := refuseTrackedLogs(ctx, project.Repo); err != nil {
		return nil, agent.Config{}, nil, err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, openCodeBinName, agent.NotStreaming)
	cfg, err := openCodeConfig(ctx, project.Repo, bin, status.Line, errout)
	if err != nil {
		return nil, agent.Config{}, nil, err
	}
	return project, cfg, status, nil
}
