package claude

import (
	"context"
	"fmt"
	"io"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// SessionEnv is the session-ID environment variable Claude Code sets in its
// shell tool.
const SessionEnv = "CLAUDE_CODE_SESSION_ID"

// Attach follows an existing Claude session in this checkout without
// launching or controlling Claude.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, "Claude", claudeBinName, "")
	cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("the Claude session to attach: %w", err)
	}
	return agentrun.Attach(ctx, agentrun.AttachConfig{
		Options: o, Project: project, Agent: "Claude", Program: claudeBinName,
		SessionID: session.ID, Out: out, Status: status,
		Follow: func(ctx context.Context, s *agentrun.Streaming, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}
