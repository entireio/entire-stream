package codex

import (
	"context"
	"fmt"
	"io"
	"os"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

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
	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	cfg.Claim = s.Client.Claim
	logPath, err := agentrun.RunLog(project.Repo, codexBinName, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Attach(ctx, agentrun.AttachConfig{
		Agent: agent.AgentName, SessionID: session.ID, Link: s.Link(session.ID),
		Out: out, Status: status, Log: logPath,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Codex session %s: %w", session.ID, err)
			}
			return nil
		},
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}
