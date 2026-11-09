// Package cursor is entire stream cursor, and attach and list for Cursor
// CLI sessions (cursor:<id>): which session cursor-agent's arguments choose
// (args.go), Cursor's folders, and following it with internal/cursor.
package cursor

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	agent "github.com/entireio/entire-stream/internal/cursor"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

const (
	// cursorBinName is the cursor-agent launched, from PATH.
	cursorBinName = "cursor-agent"
	// Name is the command's name for Cursor: entire stream cursor,
	// and cursor:<id> references.
	Name = "cursor"
)

// Command is entire stream cursor.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "Run Cursor (cursor-agent) here and stream it", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const cursorUsage = "entire stream cursor [--context NAME] [-- cursor-agent-args...]"

// cursorAbout describes `entire stream cursor` in its -h.
const cursorAbout = `Runs cursor-agent in this terminal and streams the session to Entire while
it runs. Arguments after -- go to cursor-agent.

Examples:
  entire stream cursor
  entire stream cursor -- --resume <session-id>
  entire stream cursor -- --continue

Log: .entire/tmp/logs/cursor-<session-id>.log
`

// Cursor's environment (cursor-config's paths.js), each read when it is set
// to more than blanks.
const (
	// cursorDataDirEnv moves Cursor's transcripts; entire stream cursor
	// follows the default folder only.
	cursorDataDirEnv = "CURSOR_DATA_DIR"
	// cursorConfigDirEnv, else $XDG_CONFIG_HOME/cursor, is where Cursor
	// keeps its session list.
	cursorConfigDirEnv = "CURSOR_CONFIG_DIR"
	xdgConfigHomeEnv   = "XDG_CONFIG_HOME"
)

// cursorOptions are `entire stream cursor`'s flags and the arguments after
// them, which go to cursor-agent.
type cursorOptions struct {
	agentrun.Options

	args []string
}

func parseCursorFlags(args []string, errout io.Writer) (cursorOptions, error) {
	var o cursorOptions
	flags := agentrun.NewFlagSet("entire stream cursor", cursorUsage, cursorAbout, errout)
	o.Define(flags) // agentrun.Options'
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// cursorConfig is the cursor.Config of checkout repo: Cursor's folders, as
// Cursor finds them. CURSOR_DATA_DIR is refused.
func cursorConfig(repo string, report func(string)) (agent.Config, error) {
	if v := os.Getenv(cursorDataDirEnv); strings.TrimSpace(v) != "" {
		return agent.Config{}, fmt.Errorf("cursor: %s=%q moves Cursor's transcripts; entire stream follows Cursor's default folder (~/.cursor) only: unset it to stream", cursorDataDirEnv, v)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return agent.Config{}, fmt.Errorf("resolve user home: %w", err)
	}
	config := filepath.Join(home, ".cursor")
	if v := os.Getenv(cursorConfigDirEnv); strings.TrimSpace(v) != "" {
		config = v
	} else if v := os.Getenv(xdgConfigHomeEnv); strings.TrimSpace(v) != "" {
		config = filepath.Join(v, "cursor")
	}
	if config, err = filepath.Abs(config); err != nil {
		return agent.Config{}, fmt.Errorf("resolve Cursor's config folder: %w", err)
	}
	return agent.Config{Repo: repo, DataDir: filepath.Join(home, ".cursor"), ConfigDir: config, Report: report}, nil
}

// Run is `entire stream cursor`: it runs cursor-agent in this
// terminal and streams the session its arguments choose
// (chooseCursorSession) to entire-api, exiting with cursor-agent's exit
// code (an *ExitCodeError when it isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseCursorFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream cursor flags: %w", err)
	}
	bin, err := exec.LookPath(cursorBinName)
	if err != nil {
		return fmt.Errorf("find cursor-agent on PATH: %w", err)
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := agentrun.NewStatus(errout, agent.AgentName, Name, agent.NotStreaming)
	cfg, err := cursorConfig(project.Repo, status.Line)
	if err != nil {
		return err
	}
	dir := agentrun.LaunchDir(project.Repo)
	var chosen agent.Session
	pick := func(s agent.Session, err error) error {
		chosen = s
		return err
	}
	resolver := cursorResolver{
		newSession: func(id string) error {
			if err := pick(agent.Expect(cfg, dir, id)); err != nil {
				return fmt.Errorf("the Cursor session to launch: %w", err)
			}
			return nil
		},
		resume: func(id string) error {
			if err := pick(agent.Locate(cfg, id)); err != nil {
				return fmt.Errorf("--resume %s: %w", id, err)
			}
			return nil
		},
		latest: func() (string, error) {
			err := pick(agent.Latest(cfg, dir))
			if errors.Is(err, agent.ErrUnknownSession) {
				return "", fmt.Errorf("--continue: there is no Cursor session to continue in %s; start one without --continue: %w", dir, err)
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			return chosen.ID, nil
		},
	}
	cursorArgs, err := chooseCursorSession(o.args, resolver, agentrun.NewSessionID)
	if err != nil {
		return err
	}
	// Cursor finds a chat by the folder it runs in: run it where the session
	// ran, which must still be there (run elsewhere, cursor-agent would not
	// find the chat, and the stream would watch a folder it never writes).
	if agentrun.Resolved(chosen.Dir) != agentrun.Resolved(dir) {
		if info, err := os.Stat(chosen.Dir); err != nil || !info.IsDir() {
			return fmt.Errorf("--resume %s: %s, where it ran, no longer exists (or is not a folder); Cursor resumes a session only in its folder", chosen.ID, chosen.Dir)
		}
		dir = chosen.Dir
		status.Printf("resuming Cursor session %s in %s, where it ran", chosen.ID, agentrun.RelativeDir(project.Repo, dir))
	}

	s, err := agentrun.StartStreaming(ctx, o.Options, project, chosen.ID, status, "entire stream "+Name)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, Name, chosen.ID)
	if err != nil {
		return err
	}
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: bin, Args: cursorArgs, Dir: dir, In: in, Out: out, Errout: errout,
		Program: cursorBinName,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, chosen, s.Starter, end); err != nil {
				return fmt.Errorf("follow Cursor session %s: %w", chosen.ID, err)
			}
			return nil
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo, true)
	return err
}

// Attach is entire stream attach cursor:<id> (ref): it streams Cursor
// session id until Ctrl-C.
func Attach(ctx context.Context, o agentrun.Options, ref, id string, errout io.Writer) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := agentrun.NewStatus(errout, agent.AgentName, Name, agent.NotStreaming)
	cfg, err := cursorConfig(project.Repo, status.Line)
	if err != nil {
		return err
	}
	session, err := agent.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	return agentrun.AttachSession(ctx, o, project, status, session.ID, session.Dir, func(ctx context.Context, st *agentrun.LinkStarter) error {
		return agent.Follow(ctx, cfg, session, st, nil)
	})
}

// List is the checkout's Cursor sessions, as rows.
func List(repo string) ([]agentrun.Listed, error) {
	cfg, err := cursorConfig(repo, nil)
	if err != nil {
		return nil, err
	}
	sessions, err := agent.List(cfg)
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", cfg.ConfigDir, err)
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, agentrun.Listed{Ref: Name + ":" + l.ID, ID: l.ID, Dir: l.Dir, Modified: l.Modified, Size: l.Size})
	}
	return rows, nil
}
