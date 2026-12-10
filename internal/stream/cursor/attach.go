package cursor

import (
	"context"
	"fmt"
	"io"

	agent "github.com/entireio/entire-stream/internal/cursor"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Attach follows an existing Cursor session in this checkout without
// launching or controlling Cursor.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := agentrun.NewStatus(errout, agent.AgentName, Name, agent.NotStreaming)
	cfg, err := cursorConfig(project.Repo, status.Line)
	if err != nil {
		return err
	}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("the Cursor session to attach: %w", err)
	}
	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, Name, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Attach(ctx, agentrun.AttachConfig{
		Agent: agent.AgentName, SessionID: session.ID, Link: s.Link(session.ID),
		Out: out, Status: status, Log: logPath,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Cursor session %s: %w", session.ID, err)
			}
			return nil
		},
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}
