package cursor

import (
	"context"
	"fmt"
	"io"

	agent "github.com/entireio/entire-stream/internal/cursor"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// SessionEnv is the session-ID environment variable Cursor sets in its shell
// tool.
const SessionEnv = "CURSOR_CONVERSATION_ID"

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
	session, err := agent.LocateAttach(cfg, id)
	if err != nil {
		return fmt.Errorf("the Cursor session to attach: %w", err)
	}
	return agentrun.Attach(ctx, agentrun.AttachConfig{
		Options: o, Project: project, Agent: agent.AgentName, Program: Name,
		SessionID: session.ID, Out: out, Status: status,
		Follow: func(ctx context.Context, s *agentrun.Streaming, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Cursor session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}
