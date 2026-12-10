package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/console"
)

// runFollow streams an already-running Claude Code session (identified by
// sessionID) without launching Claude. When consoleStdio is true it also runs
// the NDJSON stdin/stdout console bridge for a native-TUI plugin module.
func runFollow(ctx context.Context, o claudeOptions, in io.Reader, out, errout io.Writer) error {
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, "Claude", claudeBinName, "")
	dir := agentrun.LaunchDir(project.Repo)
	cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line}
	session, err := resumeSession(cfg, o.follow, true, &dir, status)
	if err != nil {
		return err
	}
	s, err := agentrun.StartStreaming(ctx, o.Options, project, session.ID, status, "entire stream "+claudeBinName+" --follow")
	if err != nil {
		return err
	}
	defer s.Client.Close()

	end := make(chan struct{})
	var closeEnd sync.Once
	stopFollow := func() { closeEnd.Do(func() { close(end) }) }

	followDone := make(chan error, 1)
	go func() {
		followDone <- agent.Follow(ctx, cfg, session, s.Starter, end)
	}()

	var bridgeErr error
	if o.consoleStdio {
		bridgeErr = console.RunStdio(ctx, console.StdioConfig{
			Client:       s.Client,
			SessionID:    session.ID,
			AgentName:    agent.AgentName,
			AgentVersion: o.agentVersion,
			RepoDir:      project.Repo,
			Report:       status.Line,
		}, in, out)
	} else {
		// Passive follow: announce ready on stdout and wait until stdin closes
		// (the parent plugin stopped streaming or Claude exited).
		data, mErr := json.Marshal(struct {
			Kind      string `json:"kind"`
			SessionID string `json:"session_id"`
			Web       bool   `json:"web"`
		}{"ready", session.ID, false})
		if mErr == nil {
			if _, wErr := out.Write(append(data, '\n')); wErr != nil {
				status.Line("follow ready write: " + wErr.Error())
			}
		}
		eof := make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, in) //nolint:errcheck // waiting for stdin EOF
			close(eof)
		}()
		select {
		case <-ctx.Done():
		case <-eof:
		}
	}

	stopFollow()
	followErr := <-followDone
	if bridgeErr != nil {
		return bridgeErr
	}
	if followErr != nil {
		return fmt.Errorf("follow Claude session %s: %w", session.ID, followErr)
	}
	return nil
}
