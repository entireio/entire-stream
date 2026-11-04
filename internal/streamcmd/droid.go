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

	"github.com/entireio/entire-stream/internal/droid"
)

const (
	droidBinName = "droid"
	// droidLabel names the agent in status lines.
	droidLabel = "Droid"
	// droidHomeEnv moves Droid's .factory folder out of the user's home, as
	// it does for droid.
	droidHomeEnv = "FACTORY_HOME_OVERRIDE"
)

// droidOptions are `entire stream droid`'s flags and the arguments after
// them, which go to droid.
type droidOptions struct {
	streamOptions

	args []string
}

func parseDroidFlags(args []string, errout io.Writer) (droidOptions, error) {
	var o droidOptions
	flags := newFlagSet("entire stream droid", droidUsage, droidAbout, errout)
	o.define(flags) // streamOptions'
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

// runDroid is `entire stream droid`: it runs droid in this terminal and
// streams the session droid's arguments choose (chooseDroidSession) to
// entire-api, exiting with droid's exit code (an *ExitCodeError when it
// isn't 0).
func runDroid(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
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
	project, err := resolveCheckout(ctx, ".")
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
	status := &statusWriter{w: errout, agent: droidLabel, program: droidBinName}
	dir := launchDir(project.Repo)
	cfg := droid.Config{Repo: project.Repo, Home: home, Report: status.line}

	var chosen droid.Session
	resolver := droidResolver{
		newSession: func() error {
			s, err := droid.Expect(cfg, dir)
			if err != nil {
				return fmt.Errorf("the Droid session to launch: %w", err)
			}
			chosen = s
			return nil
		},
		byID: func(id string) (string, error) {
			s, err := droid.Locate(cfg, id)
			if err != nil {
				return "", fmt.Errorf("--resume %s: %w", id, err)
			}
			chosen = s
			return s.ID, nil
		},
		latest: func() (string, error) {
			s, err := droid.Latest(cfg, dir)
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
	if chosen.CWD != "" && resolved(chosen.CWD) != resolved(dir) && filepath.IsLocal(relativeDir(project.Repo, resolved(chosen.CWD))) {
		if info, err := os.Stat(chosen.CWD); err == nil && info.IsDir() {
			dir = chosen.CWD
			status.printf("resuming Droid session %s in %s, where it ran", chosen.ID, relativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until Droid writes its file: its stream claims
	// it when it opens.
	s, err := startStreaming(ctx, o.streamOptions, project, chosen.ID, status, droidLabel)
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath, err := runLog(project.Repo, droidBinName, time.Now())
	if err != nil {
		return err
	}
	status.printf("status while droid runs: %s", logPath)
	if chosen.ID == "" {
		// A new session is the first new file after the folder's files are
		// noted: note them again, as late as possible, so a session another
		// droid starts there while the stream started isn't taken for it.
		if chosen, err = droid.Expect(cfg, dir); err != nil {
			return fmt.Errorf("the Droid session to launch: %w", err)
		}
	}
	label := cmp.Or(chosen.ID, "(new)")
	err = launch(ctx, launchConfig{
		bin: droidBin, args: droidArgs, dir: dir, env: env, in: in, out: out, errout: errout,
		agent: droidBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := droid.Follow(ctx, cfg, chosen, s.starter, end); err != nil {
				return fmt.Errorf("follow Droid session %s: %w", label, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, logPath)
	return err
}
