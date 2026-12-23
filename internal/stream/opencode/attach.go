package opencode

import (
	"context"
	"fmt"
	"io"

	agent "github.com/entireio/entire-stream/internal/opencode"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// SessionEnv is the session-ID environment variable OpenCode 2 sets in its
// shell tool.
const SessionEnv = "OPENCODE_SESSION_ID"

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
	// agentrun.Attach claims the session (StartStreaming) before it
	// follows: its log is written before its stream starts.
	cfg.Claimed = true
	return agentrun.Attach(ctx, agentrun.AttachConfig{
		Options: o, Project: project, Agent: agent.AgentName, Program: openCodeBinName,
		SessionID: session.ID, Out: out, Status: status,
		Follow: func(ctx context.Context, s *agentrun.Streaming, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow OpenCode session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}
