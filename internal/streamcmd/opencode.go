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
	"strings"

	"github.com/entireio/entire-stream/internal/opencode"
)

const (
	// openCodeBinName is the opencode launched, from PATH; also the
	// command's name for OpenCode (entire stream opencode, opencode:<id>).
	openCodeBinName = "opencode"
	// xdgDataHomeEnv, else ~/.local/share, holds OpenCode's data folder.
	xdgDataHomeEnv = "XDG_DATA_HOME"
)

// openCodeOptions are `entire stream opencode`'s flags and the arguments
// after them, which go to opencode.
type openCodeOptions struct {
	streamOptions

	args []string
}

func parseOpenCodeFlags(args []string, errout io.Writer) (openCodeOptions, error) {
	var o openCodeOptions
	flags := newFlagSet("entire stream opencode", openCodeUsage, openCodeAbout, errout)
	o.define(flags) // streamOptions'
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// openCodeConfig is the opencode.Config of checkout repo, with bin as
// opencode: its version (`opencode --version`, which picks its commands)
// and OpenCode's data folder, as OpenCode finds it (both versions keep it
// there).
func openCodeConfig(ctx context.Context, repo, bin string, report func(string)) (opencode.Config, error) {
	data := os.Getenv(xdgDataHomeEnv)
	if strings.TrimSpace(data) == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return opencode.Config{}, fmt.Errorf("resolve user home: %w", err)
		}
		data = filepath.Join(home, ".local", "share")
	}
	data, err := filepath.Abs(filepath.Join(data, "opencode"))
	if err != nil {
		return opencode.Config{}, fmt.Errorf("resolve OpenCode's data folder: %w", err)
	}
	return opencode.Config{Repo: repo, Bin: bin, Version: opencode.DetectVersion(ctx, bin), DataDir: data, Report: report}, nil
}

// runOpenCode is `entire stream opencode`: it runs opencode in this
// terminal and streams the session its arguments choose
// (chooseOpenCodeSession) to entire-api, exiting with opencode's exit code
// (an *ExitCodeError when it isn't 0).
func runOpenCode(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseOpenCodeFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream opencode flags: %w", err)
	}
	bin, err := exec.LookPath(openCodeBinName)
	if err != nil {
		return fmt.Errorf("find opencode on PATH: %w", err)
	}
	if bin, err = filepath.Abs(bin); err != nil {
		return fmt.Errorf("find opencode on PATH: %w", err)
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := &statusWriter{w: errout, agent: opencode.AgentName, program: openCodeBinName}
	cfg, err := openCodeConfig(ctx, project.Repo, bin, status.line)
	if err != nil {
		return err
	}
	dir := launchDir(project.Repo)
	var chosen opencode.Session
	resolver := openCodeResolver{
		resume: func(id string) error {
			s, err := opencode.Locate(ctx, cfg, id)
			if err != nil {
				return fmt.Errorf("--session %s: %w", id, err)
			}
			chosen = s
			return nil
		},
		latest: func() (string, error) {
			s, err := opencode.Latest(ctx, cfg, dir)
			if errors.Is(err, opencode.ErrUnknownSession) {
				return "", fmt.Errorf("--continue: there is no OpenCode session to continue in %s; start one without --continue: %w", dir, err)
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			chosen = s
			return s.ID, nil
		},
	}
	spec := openCode2Args
	if cfg.Version.V1 {
		spec = openCode1Args
	}
	openCodeArgs, fresh, err := chooseOpenCodeSession(o.args, spec, resolver)
	if err != nil {
		return err
	}
	status.printf("opencode %s: %s", cmp.Or(cfg.Version.Raw, "(version unreadable)"), openCodeCommands(cfg.Version))
	if fresh {
		chosen = opencode.Session{} // a fork is a new session, run here
	} else if resolved(chosen.Dir) != resolved(dir) {
		// Run opencode where the session ran, as for the other agents.
		if info, err := os.Stat(chosen.Dir); err == nil && info.IsDir() {
			dir = chosen.Dir
			status.printf("resuming OpenCode session %s in %s, where it ran", chosen.ID, relativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until OpenCode creates it: its stream claims
	// it when it opens.
	s, err := startStreaming(ctx, o.streamOptions, project, chosen.ID, status, opencode.AgentName, "entire stream "+openCodeBinName)
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath, err := runLog(project.Repo, openCodeBinName, chosen.ID)
	if err != nil {
		return err
	}
	if fresh {
		// Note OpenCode's sessions as late as possible, so one another
		// opencode starts here meanwhile isn't taken for the new one.
		if chosen, err = opencode.Expect(ctx, cfg, dir); err != nil {
			return fmt.Errorf("the OpenCode session to launch: %w", err)
		}
	}
	label := cmp.Or(chosen.ID, "(new)")
	err = launch(ctx, launchConfig{
		bin: bin, args: openCodeArgs, dir: dir, in: in, out: out, errout: errout,
		agent: openCodeBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := opencode.Follow(ctx, cfg, chosen, s.starter, end); err != nil {
				return fmt.Errorf("follow OpenCode session %s: %w", label, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, true)
	return err
}

// attachOpenCode is runAttach for opencode:<id>.
func attachOpenCode(ctx context.Context, o streamOptions, ref, id string, errout io.Writer) error {
	bin, err := exec.LookPath(openCodeBinName)
	if err != nil {
		return fmt.Errorf("find opencode on PATH: %w", err)
	}
	if bin, err = filepath.Abs(bin); err != nil {
		return fmt.Errorf("find opencode on PATH: %w", err)
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := &statusWriter{w: errout, agent: opencode.AgentName, program: openCodeBinName}
	cfg, err := openCodeConfig(ctx, project.Repo, bin, status.line)
	if err != nil {
		return err
	}
	session, err := opencode.Locate(ctx, cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	return attachSession(ctx, o, project, status, session.ID, session.Dir, func(ctx context.Context, st *linkStarter) error {
		return opencode.Follow(ctx, cfg, session, st, nil)
	})
}

// openCodeListed is the checkout's OpenCode sessions, as rows; none when
// opencode is not installed.
func openCodeListed(ctx context.Context, repo string) ([]listed, error) {
	bin, err := exec.LookPath(openCodeBinName)
	if err != nil {
		return nil, nil //nolint:nilerr // no opencode: no OpenCode sessions
	}
	if bin, err = filepath.Abs(bin); err != nil {
		return nil, fmt.Errorf("find opencode on PATH: %w", err)
	}
	cfg, err := openCodeConfig(ctx, repo, bin, nil)
	if err != nil {
		return nil, err
	}
	sessions, err := opencode.List(ctx, cfg)
	if err != nil {
		return nil, err //nolint:wrapcheck // it says opencode
	}
	rows := make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: openCodeBinName + ":" + l.ID, id: l.ID, dir: l.Dir, modified: l.Modified, size: l.Size})
	}
	return rows, nil
}

// openCodeCommands says which commands opencode is asked with.
func openCodeCommands(v opencode.Version) string {
	switch {
	case v.V1:
		return "OpenCode 1's commands (export)"
	case v.Guessed:
		return "OpenCode 2's commands (session export --standalone), else OpenCode 1's"
	}
	return "OpenCode 2's commands (session export --standalone)"
}
