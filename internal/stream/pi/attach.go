package pi

import (
	"context"
	"fmt"
	"io"
	"os"

	agent "github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Attach follows an existing Pi session in this checkout without
// launching or controlling Pi.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return err
	}
	if v := os.Getenv(piSessionDirEnv); v != "" {
		return fmt.Errorf("pi: %w in the environment (%s=%q): entire stream follows Pi's default session folders only; unset it to stream", agent.ErrSessionDirSet, piSessionDirEnv, v)
	}
	status := agentrun.NewStatus(errout, agent.AgentName, piBinName, agent.NotStreaming)
	cfg := agent.Config{Repo: project.Repo, PiHome: home, Report: status.Line}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("the Pi session to attach: %w", err)
	}
	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, piBinName, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Attach(ctx, agentrun.AttachConfig{
		Agent: agent.AgentName, SessionID: session.ID, Link: s.Link(session.ID),
		Out: out, Status: status, Log: logPath,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Pi session %s: %w", session.ID, err)
			}
			return nil
		},
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}
