package codex

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Codex's environment in the commands it runs.
const (
	codexThreadEnv  = "CODEX_THREAD_ID" // its session (it follows /new)
	codexSandboxEnv = "CODEX_SANDBOX"   // set ("seatbelt") inside its sandbox, unset outside
	codexOwnUsage   = "or quit Codex and run `entire stream codex -- resume <session-id>`"
)

// errNoOwn: not a run for the agent's own session.
var errNoOwn = errors.New("not run by codex for its own session")

// ownRun is the run Run makes when Codex runs it for its own session
// (CODEX_THREAD_ID set, no codex arguments) or when StreamOwn started it;
// errNoOwn when it is neither.
func ownRun(ctx context.Context, o codexOptions, out, errout io.Writer) error {
	if ok, err := agentrun.HandedOff(ctx, func(own agentrun.Own) error { return runOwn(ctx, o, own, errout) }); ok {
		return err
	}
	id := os.Getenv(codexThreadEnv)
	if id == "" || len(o.args) > 0 {
		return errNoOwn
	}
	if os.Getenv(codexSandboxEnv) != "" {
		return errors.New("run `entire stream codex` outside Codex's sandbox (approve running it unsandboxed): streaming needs the network")
	}
	// The opt-in first: nothing is written or run in a clone that didn't.
	if err := agentrun.RequireOptInHere(ctx, agent.AgentName, codexBinName, id); err != nil {
		return err
	}
	project, cfg, _, err := codexSetup(ctx, io.Discard)
	if err != nil {
		return err
	}
	session, err := agent.Resume(cfg, id)
	if err != nil {
		return fmt.Errorf("the Codex session to stream: %w", err)
	}
	pid, err := ownWriter(ctx, cfg.CodexHome, session)
	if err != nil {
		return err
	}
	return agentrun.StreamOwn(ctx, agentrun.OwnConfig{
		Own: agentrun.Own{SessionID: id, AgentPID: pid}, Agent: agent.AgentName, Program: codexBinName,
		Args: append([]string{codexBinName}, o.Args()...),
		Repo: project.Repo, Out: out, Keep: []string{codexHomeEnv},
	})
}

func ownWriter(ctx context.Context, home string, session agent.Session) (int, error) {
	if session.Desktop() {
		return desktopWriter(ctx, home, session.ID)
	}
	id := session.ID
	if !session.Terminal() {
		return 0, fmt.Errorf("session %s isn't a terminal codex's (an unsupported client started it): its writer cannot be identified; %s", id, codexOwnUsage)
	}
	// Codex runs its commands under its shared app-server, not under its
	// window: the window is the one codex working in the session's folder.
	pids, err := otherCodex(session.Dir)
	switch {
	case err != nil:
		return 0, fmt.Errorf("find the Codex window of session %s: %w", id, err)
	case len(pids) == 0:
		return 0, fmt.Errorf("no Codex window is open in %s, where session %s runs: %s", session.Dir, id, codexOwnUsage)
	case len(pids) > 1:
		return 0, fmt.Errorf("%d Codex windows are open in %s and nothing tells which runs session %s: quit the others, %s", len(pids), session.Dir, id, codexOwnUsage)
	}
	return pids[0], nil
}

// runOwn is the background run ownRun starts: it streams Codex session
// own.SessionID until the Codex window own.AgentPID exits, then closes it
// (after the rest of a turn Codex still runs, as a launch does). Every
// failure before the stream starts goes back to ownRun (OwnReady).
func runOwn(ctx context.Context, o codexOptions, own agentrun.Own, errout io.Writer) error {
	fail := func(err error) error {
		agentrun.OwnReady("", err)
		return err
	}
	// Again here, as anything can set ENTIRE_STREAM_OWN, and first: nothing
	// is written or run in a clone that didn't opt in.
	if err := agentrun.RequireOptInHere(ctx, agent.AgentName, codexBinName, own.SessionID); err != nil {
		return fail(err)
	}
	project, cfg, status, err := codexSetup(ctx, errout)
	if err != nil {
		return fail(err)
	}
	session, err := agent.Resume(cfg, own.SessionID)
	if err != nil {
		return fail(fmt.Errorf("the Codex session to stream: %w", err))
	}
	validate := func() error {
		pid, err := ownWriter(ctx, cfg.CodexHome, session)
		if err != nil {
			return err
		}
		if pid != own.AgentPID {
			return errors.New("the writer for this Codex session changed")
		}
		return nil
	}
	if err := validate(); err != nil {
		return fail(err)
	}
	s, err := agentrun.StartOwnStreaming(ctx, o.Options, project, own, status, "entire stream "+codexBinName+" (asked by Codex)", validate)
	if err != nil {
		return fail(err)
	}
	defer s.Client.Close()
	// As in Run: a rollout log is touched only under its stream state lock.
	cfg.Claim, cfg.OtherCodex = s.Client.Claim, otherCodex
	logPath, err := agentrun.RunLog(project.Repo, codexBinName, session.ID)
	if err != nil {
		return fail(err)
	}
	agentrun.OwnReady(s.Link(session.ID), nil)
	var still func() bool
	if session.Desktop() {
		still = func() bool { return desktopStillOwned(ctx, validate) }
	}
	err = agentrun.FollowOwn(ctx, own, status, logPath, still, func(ctx context.Context, end <-chan struct{}) error {
		if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
			return fmt.Errorf("follow Codex session %s: %w", session.ID, err)
		}
		return nil
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// codexSetup is the checkout, the Codex config and the status a run on
// this checkout uses, as Run sets them up; status lines go to errout.
func codexSetup(ctx context.Context, errout io.Writer) (*agentrun.Checkout, agent.Config, *agentrun.Status, error) {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return nil, agent.Config{}, nil, fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return nil, agent.Config{}, nil, err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, codexBinName, agent.NotStreaming)
	status.KeepRefusals()
	cfg := agent.Config{Repo: project.Repo, CodexHome: home, Report: status.Line, Notice: status.Line}
	return project, cfg, status, nil
}
