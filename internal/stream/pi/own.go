package pi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	agent "github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

const (
	// piAgentEnv is "true" in the commands Pi runs (Pi sets it for itself).
	piAgentEnv = "PI_CODING_AGENT"
	// ownCommand is what the bash call of Pi's that runs this command
	// holds (Running).
	ownCommand = "stream " + piBinName
	piOwnUsage = "quit Pi and run `entire stream pi -- --session <session-id>`"
)

// Marker is how Pi says it runs a command.
var Marker = agentrun.Marker{Name: "Pi", Command: Name, Env: piAgentEnv, Value: "true", Program: piBinName}

// errNoOwn: not a run for the agent's own session.
var errNoOwn = errors.New("not run by pi for its own session")

// ownRun is the run Run makes when Pi runs it for its own session
// (PI_CODING_AGENT=true, no pi arguments) or when StreamOwn started it;
// errNoOwn when it is neither.
func ownRun(ctx context.Context, o piOptions, out, errout io.Writer) error {
	if ok, err := agentrun.HandedOff(func(own agentrun.Own) error { return runOwn(ctx, o, own, errout) }); ok {
		return err
	}
	if os.Getenv(piAgentEnv) != "true" || len(o.args) > 0 {
		return errNoOwn
	}
	project, cfg, _, err := piSetup(ctx, io.Discard)
	if err != nil {
		return err
	}
	// Pi doesn't say which session runs a command: the one whose bash call
	// running it is saved, not yet answered, is.
	session, err := agent.Running(cfg, ownCommand)
	if err != nil {
		return fmt.Errorf("the Pi session this runs in: %w: %s", err, piOwnUsage)
	}
	pid := agentrun.AncestorPID(ctx, func(args string) bool { return agentrun.RunsProgram(args, piBinName) })
	if pid == 0 {
		return fmt.Errorf("can't find the pi process this command runs under: %s", piOwnUsage)
	}
	return agentrun.StreamOwn(ctx, agentrun.OwnConfig{
		Own: agentrun.Own{SessionID: session.ID, AgentPID: pid}, Agent: agent.AgentName, Program: piBinName,
		Args: append([]string{piBinName}, o.Args()...),
		Repo: project.Repo, Out: out, Unset: []string{piAgentEnv},
	})
}

// runOwn is the background run ownRun starts: it streams Pi session
// own.SessionID until the pi process own.AgentPID exits, then closes it.
// Every failure before the stream starts goes back to ownRun (OwnReady).
func runOwn(ctx context.Context, o piOptions, own agentrun.Own, errout io.Writer) error {
	fail := func(err error) error {
		agentrun.OwnReady("", err)
		return err
	}
	project, cfg, status, err := piSetup(ctx, errout)
	if err != nil {
		return fail(err)
	}
	session, err := agent.Locate(cfg, own.SessionID)
	if err != nil {
		return fail(fmt.Errorf("the Pi session to stream: %w", err))
	}
	s, err := agentrun.StartStreaming(ctx, o.Options, project, session.ID, status, "entire stream "+piBinName+" (asked by Pi)")
	if err != nil {
		return fail(err)
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, piBinName, session.ID)
	if err != nil {
		return fail(err)
	}
	agentrun.OwnReady(s.Link(session.ID), nil)
	err = agentrun.FollowOwn(ctx, own, status, logPath, func(ctx context.Context, end <-chan struct{}) error {
		if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
			return fmt.Errorf("follow Pi session %s: %w", session.ID, err)
		}
		return nil
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// piSetup is the checkout, the Pi config and the status a run on this
// checkout uses, as Run sets them up; status lines go to errout. A
// session folder moved elsewhere (Pi's sessionDir) is refused, as Run does.
func piSetup(ctx context.Context, errout io.Writer) (*agentrun.Checkout, agent.Config, *agentrun.Status, error) {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return nil, agent.Config{}, nil, fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return nil, agent.Config{}, nil, err
	}
	if v := os.Getenv(piSessionDirEnv); v != "" {
		return nil, agent.Config{}, nil, fmt.Errorf("pi: %w in the environment (%s=%q): entire stream pi follows Pi's default session folders only", agent.ErrSessionDirSet, piSessionDirEnv, v)
	}
	status := agentrun.NewStatus(errout, agent.AgentName, piBinName, agent.NotStreaming)
	cfg := agent.Config{Repo: project.Repo, PiHome: home, Report: status.Line}
	if err := agent.CheckSessionDir(cfg, agentrun.LaunchDir(project.Repo)); err != nil {
		return nil, agent.Config{}, nil, err //nolint:wrapcheck // its message says where and what to do
	}
	return project, cfg, status, nil
}
