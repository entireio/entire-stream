// Package devin is entire stream devin, and attach and list for Devin
// sessions (devin:<id>): which session devin's arguments choose (args.go),
// and following it with internal/devin.
package devin

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	agent "github.com/entireio/entire-stream/internal/devin"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Name is the agent in entire stream: its command (entire stream devin), the
// program it runs from PATH, and its sessions' references (devin:<id>).
const Name = "devin"

const (
	// sessionsDirEnv moves the folder that holds Devin's databases.
	sessionsDirEnv = "DEVIN_SESSIONS_DIR"
	// sessionStoreEnv set to filesStore keeps sessions out of the database.
	sessionStoreEnv = "DEVIN_SESSION_STORE"
	filesStore      = "files"
)

// Command is entire stream devin.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "Devin (experimental)", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const usage = "entire stream devin [--context NAME] [-- devin-args...]"

// about describes `entire stream devin` in its -h.
const about = `Runs Devin CLI in this terminal and streams the session to Entire while it
runs. Experimental: built on sessions recorded from Devin CLI 3000.18.13, not
yet tested with Devin itself.

Arguments after -- go to devin: --resume <id> and --continue resume a session,
and a prompt goes after another --. Cloud sessions (--cloud), a path (which
opens Devin Desktop) and subcommands aren't supported. Devin keeps its sessions
in a database, which is only read; the redacted messages are logged to
.entire/tmp/devin/<session-id>.redacted.jsonl. Subagents aren't streamed.

Don't start another devin in the same folder until the new session has its
first message: when two appear together, neither is streamed.

Examples:
  entire stream devin
  entire stream devin -- -- "fix the failing test"
  entire stream devin -- --resume <session-id>
  entire stream devin -- --continue

Log: .entire/tmp/logs/devin-<session-id>.log
`

// databases are the session databases of Devin CLI and of Devin Desktop,
// where Devin keeps them. They may not exist.
func databases() (cli, desktop string, err error) {
	if os.Getenv(sessionStoreEnv) == filesStore {
		return "", "", fmt.Errorf("%s=%s keeps Devin's sessions out of its database, the only place entire stream reads them from", sessionStoreEnv, filesStore)
	}
	dir := os.Getenv(sessionsDirEnv)
	if dir == "" {
		if dir, err = dataFolder(); err != nil {
			return "", "", err
		}
	}
	if !filepath.IsAbs(dir) {
		return "", "", fmt.Errorf("the folder of Devin's sessions, %q, must be an absolute path", dir)
	}
	return filepath.Join(dir, "cli", "sessions.db"), filepath.Join(dir, "cli-next", "sessions.db"), nil
}

// dataFolder is Devin's data folder unless DEVIN_SESSIONS_DIR is set.
func dataFolder() (string, error) {
	env, fallback := "XDG_DATA_HOME", filepath.Join(".local", "share")
	if runtime.GOOS == "windows" {
		env, fallback = "APPDATA", filepath.Join("AppData", "Roaming")
	}
	data := os.Getenv(env)
	if data == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		data = filepath.Join(home, fallback)
	}
	return filepath.Join(data, "devin"), nil
}

// Run is `entire stream devin`: it runs devin in this terminal and streams
// the session its arguments choose (chooseSession) to entire-api, exiting
// with devin's exit code (an *ExitCodeError when it isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	var o agentrun.Options
	flags := agentrun.NewFlagSet("entire stream devin", usage, about, errout)
	o.Define(flags)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream devin flags: %w", err)
	}
	bin, err := exec.LookPath(Name)
	if err == nil {
		bin, err = filepath.Abs(bin) // devin may run in another folder
	}
	if err != nil {
		return fmt.Errorf("find devin on PATH: %w", err)
	}
	database, _, err := databases()
	if err != nil {
		return err
	}
	project, err := prepare(ctx)
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, Name, agent.NotStreaming)
	cfg := agent.Config{Repo: project.Repo, Database: database, Report: status.Line}
	dir := agentrun.LaunchDir(project.Repo)
	var chosen agent.Session
	devinArgs, fresh, err := chooseSession(flags.Args(), resolver{
		resume: func(id string) (err error) {
			if chosen, err = agent.Locate(ctx, cfg, id); err != nil {
				return fmt.Errorf("--resume %.40q: %w", id, err)
			}
			return nil
		},
		latest: func() (id string, err error) {
			chosen, err = agent.Latest(ctx, cfg, dir)
			if err != nil {
				return "", fmt.Errorf("--continue: %w; name the session with --resume <id>, or start a new one", err)
			}
			return chosen.ID, nil
		},
	})
	if err != nil {
		return err
	}
	if !fresh && agentrun.Resolved(chosen.Dir) != agentrun.Resolved(dir) {
		// Run devin where the session ran, as for the other agents.
		if info, err := os.Stat(chosen.Dir); err == nil && info.IsDir() {
			dir = chosen.Dir
			status.Printf("resuming Devin session %s in %s, where it ran", chosen.ID, agentrun.RelativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until Devin creates it: its stream claims it
	// when it opens.
	s, err := agentrun.StartStreaming(ctx, o, project, chosen.ID, status, "entire stream "+Name)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, Name, chosen.ID)
	if err != nil {
		return err
	}
	if fresh {
		// As late as possible, so that a session another devin starts here
		// meanwhile isn't taken for the new one.
		if chosen, err = agent.Expect(ctx, cfg, dir); err != nil {
			return fmt.Errorf("the Devin session to launch: %w", err)
		}
	}
	label := cmp.Or(chosen.ID, "(new)")
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: bin, Args: devinArgs, Dir: dir, In: in, Out: out, Errout: errout,
		Program: Name,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, chosen, s.Starter, end); err != nil {
				return fmt.Errorf("follow Devin session %s: %w", label, err)
			}
			return nil
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// prepare is the checkout, with entire stream's state kept out of git and no
// session log committed to it.
func prepare(ctx context.Context) (*agentrun.Checkout, error) {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return nil, fmt.Errorf("resolve checkout: %w", err)
	}
	if err := project.ExcludeState(ctx); err != nil {
		return nil, err
	}
	if err := refuseTrackedLogs(ctx, project.Repo); err != nil {
		return nil, err
	}
	return project, nil
}

// Attach follows an existing session of Devin CLI or Devin Desktop in this
// checkout without launching or controlling Devin.
func Attach(ctx context.Context, o agentrun.Options, id string, out, errout io.Writer) error {
	cli, desktop, err := databases()
	if err != nil {
		return err
	}
	project, err := prepare(ctx)
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, Name, agent.NotStreaming)
	cfg := agent.Config{Repo: project.Repo, Database: cli, Report: status.Line}
	session, err := agent.Locate(ctx, cfg, id)
	if errors.Is(err, agent.ErrUnknownSession) {
		cfg.Database = desktop
		session, err = agent.Locate(ctx, cfg, id)
	}
	if err != nil {
		return fmt.Errorf("the Devin session to attach: %w", err)
	}
	return agentrun.Attach(ctx, agentrun.AttachConfig{
		Options: o, Project: project, Agent: agent.AgentName, Program: Name,
		SessionID: session.ID, Out: out, Status: status,
		Follow: func(ctx context.Context, s *agentrun.Streaming, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, s.Starter, end); err != nil {
				return fmt.Errorf("follow Devin session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}

// List is the checkout's Devin sessions, as rows: those that have a session
// log here (were streamed from it), with the log's size and time, since the
// log is what the stream reads, then the others in Devin's databases, whose
// size isn't known. Devin isn't run. When git tracks a file of the logs'
// folder, none is listed (refuseTrackedLogs); when a database can't be read,
// the sessions found are listed with the error.
func List(ctx context.Context, repo string) ([]agentrun.Listed, error) {
	if err := refuseTrackedLogs(ctx, repo); err != nil {
		return nil, err
	}
	found, err := agent.List(repo)
	if err != nil {
		return nil, err //nolint:wrapcheck // its errors name Devin
	}
	cli, desktop, failed := databases()
	if failed == nil {
		for _, database := range []string{cli, desktop} {
			more, err := agent.Unstreamed(ctx, agent.Config{Repo: repo, Database: database})
			failed = errors.Join(failed, err)
			found = append(found, more...)
		}
	}
	rows := make([]agentrun.Listed, 0, len(found))
	for _, l := range found {
		rows = append(rows, agentrun.Listed{Ref: Name + ":" + l.ID, ID: l.ID, Modified: l.Modified, Size: l.Size})
	}
	return rows, failed
}

// maxTrackedNamed bounds the tracked files an error names.
const maxTrackedNamed = 3

// refuseTrackedLogs refuses the checkout's Devin session logs when git tracks
// a file in their folder (agent.LogFolder): a run streams a session's log
// from line 1 as the session's own, and one committed to the repository may
// have been planted there.
func refuseTrackedLogs(ctx context.Context, repo string) error {
	tracked, err := agentrun.Tracked(ctx, repo, agent.LogFolder)
	if err != nil {
		return fmt.Errorf("check Devin's session logs: %w", err)
	}
	if len(tracked) == 0 {
		return nil
	}
	named := slices.Clone(tracked[:min(len(tracked), maxTrackedNamed)])
	if len(tracked) > len(named) {
		named = append(named, fmt.Sprintf("and %d more", len(tracked)-len(named)))
	}
	return fmt.Errorf("not streaming Devin sessions here: git tracks %s (%s), entire stream's own session logs, so they were committed by someone and aren't this user's sessions; remove them (git rm -r %s: the files git tracks only) to stream Devin here",
		agent.LogFolder, strings.Join(named, ", "), agent.LogFolder)
}
