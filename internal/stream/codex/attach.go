package codex

import (
	"context"
	"fmt"
	"io"
	"os"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// SessionEnv is the session-ID environment variable Codex sets in its shell
// tool.
const SessionEnv = "CODEX_THREAD_ID"

// Attach follows an existing Codex session in this checkout without
// launching or controlling Codex.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, codexBinName, agent.NotStreaming)
	status.KeepRefusals()
	cfg := agent.Config{Repo: project.Repo, CodexHome: home, Report: status.Line}
	session, err := agent.Resume(cfg, id)
	if err != nil {
		return fmt.Errorf("the Codex session to attach: %w", err)
	}
	return agentrun.Attach(ctx, agentrun.AttachConfig{
		Options: o, Project: project, Agent: agent.AgentName, Program: codexBinName,
		SessionID: session.ID, Out: out, Status: status,
		Follow: func(ctx context.Context, s *agentrun.Streaming, end <-chan struct{}) error {
			cfg.Claim = s.Client.Claim
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Codex session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}
