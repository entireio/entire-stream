package claude

import (
	"context"
	"fmt"
	"io"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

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
	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, claudeBinName, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Attach(ctx, agentrun.AttachConfig{
		Agent: "Claude", SessionID: session.ID, Link: s.Link(session.ID),
		Out: out, Status: status, Log: logPath,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
			}
			return nil
		},
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}
