package droid

import (
	"context"
	"fmt"
	"io"
	"os"

	agent "github.com/entireio/entire-stream/internal/droid"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Attach follows an existing Droid session in this checkout without
// launching or controlling Droid.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := droidHome(os.Getenv(droidHomeEnv))
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, droidLabel, droidBinName, agent.NotStreaming)
	cfg := agent.Config{Repo: project.Repo, Home: home, Report: status.Line}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("the Droid session to attach: %w", err)
	}
	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, droidBinName, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Attach(ctx, agentrun.AttachConfig{
		Agent: droidLabel, SessionID: session.ID, Link: s.Link(session.ID),
		Out: out, Status: status, Log: logPath,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Droid session %s: %w", session.ID, err)
			}
			return nil
		},
	})
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}
