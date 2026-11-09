// Package pi is entire stream pi, and attach and list for Pi sessions
// (pi:<id>): which session pi's arguments choose (args.go), the checks of
// Pi's session folder settings, and following it with internal/pi.
package pi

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
	"strings"

	agent "github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

// piBinName is the pi launched, from PATH.
const piBinName = "pi"

// Name is the agent in entire stream: its command (entire stream pi) and
// its sessions' references (pi:<id>).
const Name = piBinName

// Command is entire stream pi.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "Run Pi here and stream it", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const piUsage = "entire stream pi [--context NAME] [-- pi-args...]"

// piAbout describes `entire stream pi` in its -h.
const piAbout = `Runs Pi in this terminal and streams the session to Entire while it runs.
Arguments after -- go to Pi.

Examples:
  entire stream pi
  entire stream pi -- --session <session-id>
  entire stream pi -- --continue

Log: .entire/tmp/logs/pi-<session-id>.log
`

// piHomeEnv selects Pi's home, as it does for pi.
const piHomeEnv = "PI_CODING_AGENT_DIR"

// piSessionDirEnv moves Pi's sessions out of its home's session folders,
// over Pi's sessionDir setting; entire stream pi refuses it as it does the
// setting.
const piSessionDirEnv = "PI_CODING_AGENT_SESSION_DIR"

// piHome resolves Pi's home as Pi does: home, else ~/.pi/agent; "~" and a
// leading "~/" are the user's home.
func piHome(home string) (string, error) {
	if home == "" || home == "~" || strings.HasPrefix(home, "~/") {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		switch home {
		case "":
			home = filepath.Join(userHome, ".pi", "agent")
		case "~":
			home = userHome
		default:
			home = filepath.Join(userHome, home[2:])
		}
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Pi home: %w", err)
	}
	return abs, nil
}

// piOptions are `entire stream pi`'s flags and the arguments after them,
// which go to pi.
type piOptions struct {
	agentrun.Options

	args []string
}

// piFlags defines `entire stream pi`'s flags on o.
func piFlags(o *piOptions, errout io.Writer) *flag.FlagSet {
	flags := agentrun.NewFlagSet("entire stream pi", piUsage, piAbout, errout)
	o.Define(flags) // agentrun.Options'
	return flags
}

func parsePiFlags(args []string, errout io.Writer) (piOptions, error) {
	var o piOptions
	flags := piFlags(&o, errout)
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// Run is `entire stream pi`: it runs pi in this terminal and streams the
// session pi's arguments choose (choosePiSession) to entire-api, exiting
// with pi's exit code (an *ExitCodeError when it isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parsePiFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream pi flags: %w", err)
	}
	piBin, err := exec.LookPath(piBinName)
	if err != nil {
		return fmt.Errorf("find pi on PATH: %w", err)
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, piBinName, agent.NotStreaming)
	dir := agentrun.LaunchDir(project.Repo)
	cfg := agent.Config{Repo: project.Repo, PiHome: home, Report: status.Line}

	var chosen agent.Session
	pick := func(s agent.Session, err error) (string, error) {
		if err != nil {
			return "", err
		}
		chosen = s
		return s.File, nil
	}
	launching := func(file string, err error) (string, error) {
		if err != nil {
			return "", fmt.Errorf("the Pi session to launch: %w", err)
		}
		return file, nil
	}
	resolver := piResolver{
		newFile: func() (string, error) { return launching(pick(agent.Expect(cfg, dir, ""))) },
		byPath: func(p string) (string, error) {
			abs, err := filepath.Abs(p)
			if err != nil {
				return "", fmt.Errorf("--session %s: %w", p, err)
			}
			return launching(pick(agent.Expect(cfg, dir, abs)))
		},
		byID: func(prefix string) (string, error) {
			file, err := pick(agent.Locate(cfg, prefix))
			if err != nil {
				return "", fmt.Errorf("--session %s: %w", prefix, err)
			}
			return file, nil
		},
		latest: func() (string, error) {
			l, err := agent.Latest(cfg, dir)
			if errors.Is(err, agent.ErrUnknownSession) {
				return "", nil
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			return pick(agent.Expect(cfg, dir, l.File))
		},
	}
	// Pi reads <its cwd>/.pi/settings.json: check where it runs, before
	// --session or --continue look for a session in the default folders,
	// which such a setting, or the environment, moves.
	if v := os.Getenv(piSessionDirEnv); v != "" {
		return fmt.Errorf("pi: %w in the environment (%s=%q): entire stream pi follows Pi's default session folders only; unset it to stream", agent.ErrSessionDirSet, piSessionDirEnv, v)
	}
	if err := agent.CheckSessionDir(cfg, dir); err != nil {
		return err //nolint:wrapcheck // its message says where and what to do
	}
	_, piArgs, err := choosePiSession(o.args, resolver)
	if err != nil {
		return err
	}
	// Pi resumes a session from any folder; run it where the session ran, as
	// for Claude (resumeSession), and check that folder's settings too.
	if chosen.CWD != "" && agentrun.Resolved(chosen.CWD) != agentrun.Resolved(dir) && filepath.IsLocal(agentrun.RelativeDir(project.Repo, agentrun.Resolved(chosen.CWD))) {
		if info, err := os.Stat(chosen.CWD); err == nil && info.IsDir() {
			if err := agent.CheckSessionDir(cfg, chosen.CWD); err != nil {
				return err //nolint:wrapcheck // its message says where and what to do
			}
			dir = chosen.CWD
			status.Printf("resuming Pi session %s in %s, where it ran", chosen.ID, agentrun.RelativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until Pi writes its file: its stream claims it
	// when it opens.
	s, err := agentrun.StartStreaming(ctx, o.Options, project, chosen.ID, status, "entire stream "+piBinName)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, piBinName, chosen.ID)
	if err != nil {
		return err
	}
	label := cmp.Or(chosen.ID, chosen.File) // a new file has no ID yet
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: piBin, Args: piArgs, Dir: dir, In: in, Out: out, Errout: errout,
		Program: piBinName,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, chosen, s.Starter, end); err != nil {
				return fmt.Errorf("follow Pi session %s: %w", label, err)
			}
			return nil
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo, true)
	return err
}

// Attach is entire stream attach pi:<id> (ref): it streams Pi session id
// (or the one it is a prefix of) until Ctrl-C.
func Attach(ctx context.Context, o agentrun.Options, ref, id string, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, piBinName, agent.NotStreaming)
	cfg := agent.Config{Repo: project.Repo, PiHome: home, Report: status.Line}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	// id may be a prefix: name the session by its full ID from here on.
	return agentrun.AttachSession(ctx, o, project, status, session.ID, session.Dir, func(ctx context.Context, st *agentrun.LinkStarter) error {
		return agent.Follow(ctx, cfg, session, st, nil)
	})
}

// List is the checkout's Pi sessions, as rows.
func List(repo string) ([]agentrun.Listed, error) {
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := agent.List(agent.Config{Repo: repo, PiHome: home})
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", home, err)
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, agentrun.Listed{Ref: "pi:" + l.ID, ID: l.ID, Dir: l.Dir, Modified: l.Modified, Size: l.Size})
	}
	return rows, nil
}
