// Package grok is entire stream grok, and list and attach for Grok Build
// sessions (grok:<id>): which session grok's arguments choose (args.go), and
// following it with internal/grok.
package grok

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	agent "github.com/entireio/entire-stream/internal/grok"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

// Name is the agent in entire stream: its command (entire stream grok), its
// sessions' references (grok:<id>) and its program.
const Name = "grok"

const (
	grokLabel   = "Grok"      // names the agent in status lines
	grokHomeEnv = "GROK_HOME" // moves Grok's home, as it does for grok
	grokUsage   = "entire stream grok [--context NAME] [-- grok-args...]"
	grokAbout   = `Runs Grok Build in this terminal and streams the session to Entire while it
runs. Arguments after -- go to Grok.

Examples:
  entire stream grok
  entire stream grok -- --resume <session-id>
  entire stream grok -- --continue

Log: .entire/tmp/logs/grok-<session-id>.log
`
)

// Command is entire stream grok.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, agent.AgentName, func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

// grokConfig is where the checkout's Grok sessions are.
func grokConfig(repo string, report func(string)) (agent.Config, error) {
	home := os.Getenv(grokHomeEnv)
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return agent.Config{}, fmt.Errorf("resolve user home: %w", err)
		}
		home = filepath.Join(userHome, ".grok")
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return agent.Config{}, fmt.Errorf("resolve Grok home: %w", err)
	}
	return agent.Config{Repo: repo, Home: abs, Report: report}, nil
}

// Run is `entire stream grok`: it runs grok in this terminal and streams the
// session grok's arguments choose (chooseGrokSession) to entire-api, exiting
// with grok's exit code (an *ExitCodeError when it isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	var o agentrun.Options
	flags := agentrun.NewFlagSet("entire stream grok", grokUsage, grokAbout, errout)
	o.Define(flags)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream grok flags: %w", err)
	}
	bin, err := exec.LookPath(Name)
	if err != nil {
		return fmt.Errorf("find grok on PATH: %w", err)
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := agentrun.NewStatus(errout, grokLabel, Name, agent.NotStreaming)
	cfg, err := grokConfig(project.Repo, status.Line)
	if err != nil {
		return err
	}
	if cfg.Launch, err = agent.Version(ctx, bin); err != nil {
		return err //nolint:wrapcheck // it says what is wrong
	}
	dir := agentrun.LaunchDir(project.Repo)
	var env []string
	if os.Getenv(grokHomeEnv) != "" {
		// Absolute: grok may run in another folder than this one.
		env = []string{grokHomeEnv + "=" + cfg.Home}
	}

	var session agent.Session
	grokArgs, err := chooseGrokSession(flags.Args(), grokResolver{
		expect: func(id string) (err error) {
			session, err = agent.Expect(cfg, dir, id)
			return err //nolint:wrapcheck // it says what is wrong
		},
		resume: func(id string) (err error) {
			session, err = agent.Locate(cfg, id)
			return err //nolint:wrapcheck // it says what is wrong
		},
		latest: func() (string, error) {
			var err error
			session, err = agent.Latest(cfg, dir)
			return session.ID, err //nolint:wrapcheck // it says what is wrong
		},
		newID: agentrun.NewSessionID,
	})
	if err != nil {
		return fmt.Errorf("the Grok session to stream: %w", err)
	}
	// Run grok where the session ran, as for the other agents.
	if info, err := os.Stat(session.CWD); err == nil && info.IsDir() && agentrun.Resolved(session.CWD) != agentrun.Resolved(dir) {
		dir = session.CWD
		status.Printf("resuming Grok session %s in %s, where it ran", session.ID, agentrun.RelativeDir(project.Repo, dir))
	}

	s, err := agentrun.StartStreaming(ctx, o, project, session.ID, status, "entire stream "+Name)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, Name, session.ID)
	if err != nil {
		return err
	}
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: bin, Args: grokArgs, Dir: dir, Env: env, In: in, Out: out, Errout: errout,
		Program: Name,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			return follow(ctx, cfg, session, s, end)
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo)
	return err // unwrapped: the agent's exit code must stay recognizable
}

func follow(ctx context.Context, cfg agent.Config, session agent.Session, s *agentrun.Streaming, end <-chan struct{}) error {
	if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
		return fmt.Errorf("follow Grok session %s: %w", session.ID, err)
	}
	return nil
}

// Attach follows an existing Grok session in this checkout without launching
// or controlling Grok.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := agentrun.NewStatus(errout, grokLabel, Name, agent.NotStreaming)
	cfg, err := grokConfig(project.Repo, status.Line)
	if err != nil {
		return err
	}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("the Grok session to attach: %w", err)
	}
	return agentrun.Attach(ctx, agentrun.AttachConfig{
		Options: o, Project: project, Agent: grokLabel, Program: Name,
		SessionID: session.ID, Out: out, Status: status,
		Follow: func(ctx context.Context, s *agentrun.Streaming, end <-chan struct{}) error {
			return follow(ctx, cfg, session, s, end)
		},
	})
}

// List is the checkout's Grok sessions, as rows.
func List(repo string) ([]agentrun.Listed, error) {
	cfg, err := grokConfig(repo, nil)
	if err != nil {
		return nil, err
	}
	sessions, err := agent.List(cfg)
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", cfg.Home, err)
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, agentrun.Listed{Ref: Name + ":" + l.ID, ID: l.ID, Modified: l.Modified, Size: l.Size})
	}
	return rows, nil
}
