package pi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	agent "github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

const (
	// piAgentEnv is "true" in the commands Pi runs (Pi sets it for itself).
	piAgentEnv = "PI_CODING_AGENT"
	// piSessionEnv is the session newer Pi says runs the command.
	piSessionEnv = "PI_SESSION_ID"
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
	if ok, err := agentrun.HandedOff(ctx, func(own agentrun.Own) error { return runOwn(ctx, o, own, errout) }); ok {
		return err
	}
	if os.Getenv(piAgentEnv) != "true" || len(o.args) > 0 {
		return errNoOwn
	}
	// The opt-in first: nothing is written or run in a clone that didn't.
	if err := agentrun.RequireOptInHere(ctx, agent.AgentName, piBinName, "<session id>"); err != nil {
		return err
	}
	project, cfg, _, err := piSetup(ctx, io.Discard)
	if err != nil {
		return err
	}
	session, err := piOwnSession(cfg)
	if err != nil {
		return err
	}
	pid := agentrun.AncestorPID(ctx, func(args string) bool { return agentrun.RunsProgram(args, piBinName) })
	if pid == 0 {
		return fmt.Errorf("can't find the pi process this command runs under: %s", piOwnUsage)
	}
	// The session must be the window's: Pi runs in the folder it was
	// started in, the session's (a guess could be another Pi's in a
	// sub-folder).
	if cwd, err := agentrun.ProcessDir(ctx, pid); err == nil && agentrun.Resolved(cwd) != agentrun.Resolved(session.CWD) {
		return fmt.Errorf("the Pi session found (%s) ran in %s, but the pi this command runs under works in %s: %s", session.ID, session.CWD, cwd, piOwnUsage)
	}
	if err := checkWindow(ctx, pid); err != nil {
		return err
	}
	return agentrun.StreamOwn(ctx, agentrun.OwnConfig{
		Own: agentrun.Own{SessionID: session.ID, AgentPID: pid}, Agent: agent.AgentName, Program: piBinName,
		Args: append([]string{piBinName}, o.Args()...),
		Repo: project.Repo, Out: out, Keep: []string{piHomeEnv, piSessionDirEnv},
	})
}

// piOwnSession is the Pi session this command runs in: the one newer Pi
// names (PI_SESSION_ID); else, as older Pi says none, the one whose bash
// call running this command is saved, not yet answered (agent.Running).
func piOwnSession(cfg agent.Config) (agent.Session, error) {
	if id := os.Getenv(piSessionEnv); id != "" {
		session, err := agent.Locate(cfg, id)
		if err != nil {
			return agent.Session{}, fmt.Errorf("the Pi session this runs in (%s): %w: %s", id, err, piOwnUsage)
		}
		return session, nil
	}
	session, err := agent.Running(cfg, ownCommand)
	if err != nil {
		return agent.Session{}, fmt.Errorf("the Pi session this runs in: %w: %s", err, piOwnUsage)
	}
	return session, nil
}

// checkWindow refuses pid as the window of a session that streams itself
// unless it is a pi someone types into: not print mode (-p, --print: it
// answers its prompt and exits) or a mode a program drives (--mode json or
// rpc).
func checkWindow(ctx context.Context, pid int) error {
	args, err := agentrun.ProcessArgs(ctx, pid)
	if err != nil {
		return fmt.Errorf("can't read the pi window's command line (pid %d): %w", pid, err)
	}
	words, ok := agentrun.ProgramArgs(args, piBinName)
	if !ok {
		return fmt.Errorf("process %d isn't pi: %s", pid, piOwnUsage)
	}
	if piUnattended(words) {
		return errors.New("only a Pi session you are typing into can stream itself; this one runs unattended (pi -p, or --mode json or rpc): start it with `entire stream pi` instead")
	}
	return nil
}

// piUnattended reports whether pi's arguments args run it with nobody
// typing into it: -p or --print, or --mode json or rpc.
func piUnattended(args []string) bool {
	for i, a := range args {
		mode, isMode := strings.CutPrefix(a, "--mode=")
		if a == "--mode" && i+1 < len(args) {
			mode, isMode = args[i+1], true
		}
		if a == "-p" || a == "--print" || isMode && (mode == "json" || mode == "rpc") {
			return true
		}
	}
	return false
}

// runOwn is the background run ownRun starts: it streams Pi session
// own.SessionID until the pi process own.AgentPID exits, then closes it.
// Every failure before the stream starts goes back to ownRun (OwnReady).
func runOwn(ctx context.Context, o piOptions, own agentrun.Own, errout io.Writer) error {
	fail := func(err error) error {
		agentrun.OwnReady("", err)
		return err
	}
	// Again here, as anything can set ENTIRE_STREAM_OWN, and first: nothing
	// is written or run in a clone that didn't opt in, or for a pi nobody
	// types into.
	if err := agentrun.RequireOptInHere(ctx, agent.AgentName, piBinName, own.SessionID); err != nil {
		return fail(err)
	}
	if err := checkWindow(ctx, own.AgentPID); err != nil {
		return fail(err)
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
	err = agentrun.FollowOwn(ctx, own, status, logPath, nil, func(ctx context.Context, end <-chan struct{}) error {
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
