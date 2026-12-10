package opencode

import (
	"context"
	"fmt"
	"io"

	agent "github.com/entireio/entire-stream/internal/opencode"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Attach follows an existing OpenCode session in this checkout without
// launching or controlling OpenCode.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	bin, err := findOpenCode()
	if err != nil {
		return err
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	if err := project.ExcludeState(ctx); err != nil {
		return err
	}
	if err := refuseTrackedLogs(ctx, project.Repo); err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, openCodeBinName, agent.NotStreaming)
	cfg, err := openCodeConfig(ctx, project.Repo, bin, status.Line, errout)
	if err != nil {
		return err
	}
	session, err := agent.Locate(ctx, cfg, id)
	if err != nil {
		return fmt.Errorf("the OpenCode session to attach: %w", err)
	}
	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, openCodeBinName, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Attach(ctx, agentrun.AttachConfig{
		Agent: agent.AgentName, SessionID: session.ID, Link: s.Link(session.ID),
		Out: out, Status: status, Log: logPath,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow OpenCode session %s: %w", session.ID, err)
			}
			return nil
		},
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}
