// Package claude is entire stream claude, and list for Claude
// sessions (claude:<id>): which session claude's arguments choose (args.go),
// where it ran, and following it with internal/claude.
package claude

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

// claudeBinName is the claude launched, from PATH.
const claudeBinName = "claude"

// Name is the agent in entire stream: its command (entire stream claude)
// and its sessions' references (claude:<id>).
const Name = claudeBinName

// Command is entire stream claude.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "Claude Code", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const claudeUsage = "entire stream claude [--context NAME] [--console [--no-web]] [-- claude-args...]"

// claudeAbout describes `entire stream claude` in its -h.
const claudeAbout = `Runs Claude in this terminal and streams the session to Entire while it
runs. Arguments after -- go to Claude.

With --console, Claude runs headless under a session host instead: type,
answer its permission requests and interrupt it from this terminal or from
the session's page on entire.com (--no-web: the web only watches). Resuming
a console session (entire stream claude:<session-id>) runs it in the
console again.

Examples:
  entire stream claude
  entire stream claude -- --resume <session-id>
  entire stream claude -- --continue
  entire stream claude --console
  entire stream claude --console --no-web -- --model haiku
  entire stream claude:<session-id>

Log: .entire/tmp/logs/claude-<session-id>.log
`

// claudeHomeEnv selects Claude's home, as it does for claude.
const claudeHomeEnv = "CLAUDE_CONFIG_DIR"

// claudeOptions are `entire stream claude`'s flags and the arguments after
// them, which go to claude.
type claudeOptions struct {
	agentrun.Options

	console bool // run Claude headless under a session host
	noWeb   bool // with the console: the web only watches
	args    []string
	raw     []string // the command's own arguments, as given: its session host's
}

// claudeFlags defines `entire stream claude`'s flags on o.
func claudeFlags(o *claudeOptions, errout io.Writer) *flag.FlagSet {
	flags := agentrun.NewFlagSet("entire stream claude", claudeUsage, claudeAbout, errout)
	o.Define(flags) // agentrun.Options'
	flags.BoolVar(&o.console, "console", false, "Run Claude headless under a session host: type, answer permissions and interrupt from this terminal or from the session's page on entire.com")
	flags.BoolVar(&o.noWeb, "no-web", false, "With --console: the web only watches (no prompts, permission answers or interrupts from entire.com)")
	return flags
}

func parseClaudeFlags(args []string, errout io.Writer) (claudeOptions, error) {
	var o claudeOptions
	flags := claudeFlags(&o, errout)
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	if o.noWeb && !o.console && !scanClaudeArgs(o.args).hasResume { // a console session resumed may take it
		return o, errors.New("--no-web goes with --console")
	}
	return o, nil
}

// Run is `entire stream claude`: it runs claude in this terminal and
// streams the session claude's arguments choose (chooseSession) to
// entire-api, exiting with claude's exit code (an *ExitCodeError when it
// isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseClaudeFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream claude flags: %w", err)
	}
	o.raw = args
	if o.console {
		return runConsole(ctx, o, in, out, errout)
	}
	if id, ok := resumedConsole(ctx, o.args); ok {
		return resumeConsole(ctx, o, id, in, out, errout)
	}
	if o.noWeb {
		return errors.New("--no-web goes with --console")
	}
	claudeBin, err := exec.LookPath(claudeBinName)
	if err != nil {
		return fmt.Errorf("find claude on PATH: %w", err)
	}
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, "Claude", claudeBinName, "")
	dir := agentrun.LaunchDir(project.Repo)
	cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line}
	latest := func() (string, error) {
		l, err := agent.Latest(cfg, dir)
		if errors.Is(err, agent.ErrUnknownSession) {
			return "", fmt.Errorf("--continue: there is no Claude session to continue in %s; start one without --continue: %w", dir, err)
		}
		if err != nil {
			return "", fmt.Errorf("--continue: %w", err)
		}
		return l.ID, nil
	}
	id, claudeArgs, resumed, err := chooseSession(o.args, latest, agentrun.NewSessionID)
	if err != nil {
		return err
	}
	session, err := resumeSession(cfg, id, resumed, &dir, status)
	if err != nil {
		return err
	}

	s, err := agentrun.StartStreaming(ctx, o.Options, project, id, status, "entire stream "+claudeBinName)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, claudeBinName, id)
	if err != nil {
		return err
	}
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: claudeBin, Args: claudeArgs, Dir: dir, In: in, Out: out, Errout: errout,
		Program: claudeBinName,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
			}
			return nil
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// resumeSession is the session claude is launched with in *dir. A session
// --resume names is found where it is (claude.Locate), and claude runs in
// the folder it ran in, whose project store holds its transcript (claude
// resumes it from any folder but keeps appending to that transcript); *dir
// becomes that folder when it differs and still exists, which is reported.
// It must be in the checkout. One that doesn't exist yet, one whose
// transcript doesn't say where it ran (claude.ErrUnreadable: claude still
// resumes it, so it isn't refused), and any other session, is expected in
// *dir (claude.Expect).
func resumeSession(cfg agent.Config, id string, resumed bool, dir *string, status *agentrun.Status) (agent.Session, error) {
	if resumed {
		session, err := agent.Locate(cfg, id)
		switch {
		case err == nil:
			if info, err := os.Stat(session.Dir); err == nil && info.IsDir() && agentrun.Resolved(session.Dir) != agentrun.Resolved(*dir) {
				*dir = session.Dir
				status.Printf("resuming Claude session %s in %s, where it ran", id, agentrun.RelativeDir(cfg.Repo, session.Dir))
			}
			return session, nil
		case !errors.Is(err, agent.ErrUnknownSession) && !errors.Is(err, agent.ErrUnreadable):
			return agent.Session{}, fmt.Errorf("the Claude session to resume: %w", err)
		}
	}
	session, err := agent.Expect(cfg, *dir, id)
	if err != nil {
		return agent.Session{}, fmt.Errorf("the Claude session to launch: %w", err)
	}
	return session, nil
}

// claudeHome resolves Claude's home: home, else ~/.claude.
func claudeHome(home string) (string, error) {
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = filepath.Join(userHome, ".claude")
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Claude home: %w", err)
	}
	return abs, nil
}

// checkoutAndHome resolves the checkout (git's root of the current folder)
// and Claude's home ($CLAUDE_CONFIG_DIR, else ~/.claude).
func checkoutAndHome(ctx context.Context) (*agentrun.Checkout, string, error) {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return nil, "", fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := claudeHome(os.Getenv(claudeHomeEnv))
	if err != nil {
		return nil, "", err
	}
	return project, home, nil
}

// List is the checkout's Claude sessions, as rows.
func List(repo string) ([]agentrun.Listed, error) {
	home, err := claudeHome(os.Getenv(claudeHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := agent.List(agent.Config{Repo: repo, ClaudeHome: home})
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", home, err)
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, agentrun.Listed{Ref: "claude:" + l.ID, ID: l.ID, Modified: l.Modified, Size: l.Size})
	}
	return rows, nil
}
