package streamcmd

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
	"time"

	"github.com/entireio/entire-stream/internal/pi"
)

// piOptions are `entire stream pi`'s flags and the arguments after them,
// which go to pi.
type piOptions struct {
	streamOptions

	args []string
}

// piFlags defines `entire stream pi`'s flags on o.
func piFlags(o *piOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire stream pi", piUsage, piAbout, errout)
	o.define(flags) // streamOptions'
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

// runPi is `entire stream pi`: it runs pi in this terminal and streams the
// session pi's arguments choose (choosePiSession) to entire-api, exiting
// with pi's exit code (an *ExitCodeError when it isn't 0).
func runPi(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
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
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return err
	}
	status := &statusWriter{w: errout, agent: "Pi", program: piBinName}
	dir := launchDir(project.Repo)
	cfg := pi.Config{Repo: project.Repo, PiHome: home, Report: status.line}

	var chosen pi.Session
	pick := func(s pi.Session, err error) (string, error) {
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
		newFile: func() (string, error) { return launching(pick(pi.Expect(cfg, dir, ""))) },
		byPath: func(p string) (string, error) {
			abs, err := filepath.Abs(p)
			if err != nil {
				return "", fmt.Errorf("--session %s: %w", p, err)
			}
			return launching(pick(pi.Expect(cfg, dir, abs)))
		},
		byID: func(prefix string) (string, error) {
			file, err := pick(pi.Locate(cfg, prefix))
			if err != nil {
				return "", fmt.Errorf("--session %s: %w", prefix, err)
			}
			return file, nil
		},
		latest: func() (string, error) {
			l, err := pi.Latest(cfg, dir)
			if errors.Is(err, pi.ErrUnknownSession) {
				return "", nil
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			return pick(pi.Expect(cfg, dir, l.File))
		},
	}
	// Pi reads <its cwd>/.pi/settings.json: check where it runs, before
	// --session or --continue look for a session in the default folders,
	// which such a setting, or the environment, moves.
	if v := os.Getenv(piSessionDirEnv); v != "" {
		return fmt.Errorf("pi: %w in the environment (%s=%q): entire stream pi follows Pi's default session folders only; unset it to stream", pi.ErrSessionDirSet, piSessionDirEnv, v)
	}
	if err := pi.CheckSessionDir(cfg, dir); err != nil {
		return err //nolint:wrapcheck // its message says where and what to do
	}
	_, piArgs, err := choosePiSession(o.args, resolver)
	if err != nil {
		return err
	}
	// Pi resumes a session from any folder; run it where the session ran, as
	// for Claude (resumeSession), and check that folder's settings too.
	if chosen.CWD != "" && resolved(chosen.CWD) != resolved(dir) && filepath.IsLocal(relativeDir(project.Repo, resolved(chosen.CWD))) {
		if info, err := os.Stat(chosen.CWD); err == nil && info.IsDir() {
			if err := pi.CheckSessionDir(cfg, chosen.CWD); err != nil {
				return err //nolint:wrapcheck // its message says where and what to do
			}
			dir = chosen.CWD
			status.printf("resuming Pi session %s in %s, where it ran", chosen.ID, relativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until Pi writes its file: its stream claims it
	// when it opens.
	s, err := startStreaming(ctx, o.streamOptions, project, chosen.ID, status, "Pi")
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath, err := runLog(project.Repo, piBinName, time.Now())
	if err != nil {
		return err
	}
	status.printf("status while pi runs: %s", logPath)
	label := cmp.Or(chosen.ID, chosen.File) // a new file has no ID yet
	err = launch(ctx, launchConfig{
		bin: piBin, args: piArgs, dir: dir, in: in, out: out, errout: errout,
		agent: piBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := pi.Follow(ctx, cfg, chosen, s.starter, end); err != nil {
				return fmt.Errorf("follow Pi session %s: %w", label, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, logPath)
	return err
}
