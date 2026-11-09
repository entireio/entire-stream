// Package droid is entire stream droid, and attach and list for Factory AI
// Droid sessions (droid:<id>): which session droid's arguments choose
// (args.go), and following it with internal/droid.
package droid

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

	agent "github.com/entireio/entire-stream/internal/droid"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

const (
	droidBinName = "droid"
	// droidLabel names the agent in status lines.
	droidLabel = "Droid"
	// droidHomeEnv moves Droid's .factory folder out of the user's home, as
	// it does for droid.
	droidHomeEnv = "FACTORY_HOME_OVERRIDE"
)

// Name is the agent in entire stream: its command (entire stream droid)
// and its sessions' references (droid:<id>).
const Name = droidBinName

// Command is entire stream droid.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "Run Droid here and stream it", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const droidUsage = "entire stream droid [--context NAME] [-- droid-args...]"

// droidAbout describes `entire stream droid` in its -h.
const droidAbout = `Runs Droid in this terminal and streams the session to Entire while it
runs. Arguments after -- go to Droid.

Examples:
  entire stream droid
  entire stream droid -- --resume <session-id>
  entire stream droid -- --resume --last

Log: .entire/tmp/logs/droid-<session-id>.log
`

// helpCmd is droid's help subcommand.
const helpCmd = "help"

// droidOptions are `entire stream droid`'s flags and the arguments after
// them, which go to droid.
type droidOptions struct {
	agentrun.Options

	args []string
}

func parseDroidFlags(args []string, errout io.Writer) (droidOptions, error) {
	var o droidOptions
	flags := agentrun.NewFlagSet("entire stream droid", droidUsage, droidAbout, errout)
	o.Define(flags) // agentrun.Options'
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// droidHome is the folder holding Droid's .factory: home, else the user's
// home.
func droidHome(home string) (string, error) {
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = userHome
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Factory home: %w", err)
	}
	return abs, nil
}

// Run is `entire stream droid`: it runs droid in this terminal and
// streams the session droid's arguments choose (chooseDroidSession) to
// entire-api, exiting with droid's exit code (an *ExitCodeError when it
// isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseDroidFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream droid flags: %w", err)
	}
	droidBin, err := exec.LookPath(droidBinName)
	if err != nil {
		return fmt.Errorf("find droid on PATH: %w", err)
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := droidHome(os.Getenv(droidHomeEnv))
	if err != nil {
		return err
	}
	var env []string
	if os.Getenv(droidHomeEnv) != "" {
		// droid resolves a relative one against its own folder, which may
		// not be this one: give it the home the stream watches.
		env = []string{droidHomeEnv + "=" + home}
	}
	status := agentrun.NewStatus(errout, droidLabel, droidBinName, agent.NotStreaming)
	dir := agentrun.LaunchDir(project.Repo)
	cfg := agent.Config{Repo: project.Repo, Home: home, Report: status.Line}

	var chosen agent.Session
	resolver := droidResolver{
		newSession: func() error {
			s, err := agent.Expect(cfg, dir)
			if err != nil {
				return fmt.Errorf("the Droid session to launch: %w", err)
			}
			chosen = s
			return nil
		},
		byID: func(id string) (string, error) {
			s, err := agent.Locate(cfg, id)
			if err != nil {
				return "", fmt.Errorf("--resume %s: %w", id, err)
			}
			chosen = s
			return s.ID, nil
		},
		latest: func() (string, error) {
			s, err := agent.Latest(cfg, dir)
			if err != nil {
				return "", fmt.Errorf("--resume --last: %w", err)
			}
			chosen = s
			return s.ID, nil
		},
	}
	droidArgs, err := chooseDroidSession(o.args, resolver)
	if err != nil {
		return err
	}
	// Run droid where the session ran, as for Claude and Pi.
	if chosen.CWD != "" && agentrun.Resolved(chosen.CWD) != agentrun.Resolved(dir) && filepath.IsLocal(agentrun.RelativeDir(project.Repo, agentrun.Resolved(chosen.CWD))) {
		if info, err := os.Stat(chosen.CWD); err == nil && info.IsDir() {
			dir = chosen.CWD
			status.Printf("resuming Droid session %s in %s, where it ran", chosen.ID, agentrun.RelativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until Droid writes its file: its stream claims
	// it when it opens.
	s, err := agentrun.StartStreaming(ctx, o.Options, project, chosen.ID, status, "entire stream "+droidBinName)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, droidBinName, chosen.ID)
	if err != nil {
		return err
	}
	if chosen.ID == "" {
		// A new session is the first new file after the folder's files are
		// noted: note them again, as late as possible, so a session another
		// droid starts there while the stream started isn't taken for it.
		if chosen, err = agent.Expect(cfg, dir); err != nil {
			return fmt.Errorf("the Droid session to launch: %w", err)
		}
	}
	label := cmp.Or(chosen.ID, "(new)")
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: droidBin, Args: droidArgs, Dir: dir, Env: env, In: in, Out: out, Errout: errout,
		Program: droidBinName,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, chosen, s.Starter, end); err != nil {
				return fmt.Errorf("follow Droid session %s: %w", label, err)
			}
			return nil
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo, true)
	return err
}

// Attach is entire stream attach droid:<id> (ref): it streams Droid session
// id (or the one it is a prefix of) until Ctrl-C.
func Attach(ctx context.Context, o agentrun.Options, ref, id string, errout io.Writer) error {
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
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	// id may be a prefix: name the session by its full ID from here on.
	return agentrun.AttachSession(ctx, o, project, status, session.ID, session.Dir, func(ctx context.Context, st *agentrun.LinkStarter) error {
		return agent.Follow(ctx, cfg, session, st, nil)
	})
}

// List is the checkout's Droid sessions, as rows.
func List(repo string) ([]agentrun.Listed, error) {
	home, err := droidHome(os.Getenv(droidHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := agent.List(agent.Config{Repo: repo, Home: home})
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", home, err)
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, agentrun.Listed{Ref: "droid:" + l.ID, ID: l.ID, Dir: l.Dir, Modified: l.Modified, Size: l.Size})
	}
	return rows, nil
}
