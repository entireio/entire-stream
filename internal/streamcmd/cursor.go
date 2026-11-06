package streamcmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/entireio/entire-stream/internal/cursor"
)

const (
	// cursorBinName is the cursor-agent launched, from PATH.
	cursorBinName = "cursor-agent"
	// cursorAgent is the command's name for Cursor: entire stream cursor,
	// and cursor:<id> references.
	cursorAgent = "cursor"
)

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
	streamOptions

	args []string
}

func parseCursorFlags(args []string, errout io.Writer) (cursorOptions, error) {
	var o cursorOptions
	flags := newFlagSet("entire stream cursor", cursorUsage, cursorAbout, errout)
	o.define(flags) // streamOptions'
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// cursorConfig is the cursor.Config of checkout repo: Cursor's folders, as
// Cursor finds them. CURSOR_DATA_DIR is refused.
func cursorConfig(repo string, report func(string)) (cursor.Config, error) {
	if v := os.Getenv(cursorDataDirEnv); strings.TrimSpace(v) != "" {
		return cursor.Config{}, fmt.Errorf("cursor: %s=%q moves Cursor's transcripts; entire stream follows Cursor's default folder (~/.cursor) only: unset it to stream", cursorDataDirEnv, v)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return cursor.Config{}, fmt.Errorf("resolve user home: %w", err)
	}
	config := filepath.Join(home, ".cursor")
	if v := os.Getenv(cursorConfigDirEnv); strings.TrimSpace(v) != "" {
		config = v
	} else if v := os.Getenv(xdgConfigHomeEnv); strings.TrimSpace(v) != "" {
		config = filepath.Join(v, "cursor")
	}
	if config, err = filepath.Abs(config); err != nil {
		return cursor.Config{}, fmt.Errorf("resolve Cursor's config folder: %w", err)
	}
	return cursor.Config{Repo: repo, DataDir: filepath.Join(home, ".cursor"), ConfigDir: config, Report: report}, nil
}

// runCursor is `entire stream cursor`: it runs cursor-agent in this
// terminal and streams the session its arguments choose
// (chooseCursorSession) to entire-api, exiting with cursor-agent's exit
// code (an *ExitCodeError when it isn't 0).
func runCursor(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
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
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := &statusWriter{w: errout, agent: "Cursor", program: cursorAgent}
	cfg, err := cursorConfig(project.Repo, status.line)
	if err != nil {
		return err
	}
	dir := launchDir(project.Repo)
	var chosen cursor.Session
	pick := func(s cursor.Session, err error) error {
		chosen = s
		return err
	}
	resolver := cursorResolver{
		newSession: func(id string) error {
			if err := pick(cursor.Expect(cfg, dir, id)); err != nil {
				return fmt.Errorf("the Cursor session to launch: %w", err)
			}
			return nil
		},
		resume: func(id string) error {
			if err := pick(cursor.Locate(cfg, id)); err != nil {
				return fmt.Errorf("--resume %s: %w", id, err)
			}
			return nil
		},
		latest: func() (string, error) {
			err := pick(cursor.Latest(cfg, dir))
			if errors.Is(err, cursor.ErrUnknownSession) {
				return "", fmt.Errorf("--continue: there is no Cursor session to continue in %s; start one without --continue: %w", dir, err)
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			return chosen.ID, nil
		},
	}
	cursorArgs, err := chooseCursorSession(o.args, resolver, newSessionID)
	if err != nil {
		return err
	}
	// Cursor finds a chat by the folder it runs in: run it where the session
	// ran, which must still be there (run elsewhere, cursor-agent would not
	// find the chat, and the stream would watch a folder it never writes).
	if resolved(chosen.Dir) != resolved(dir) {
		if info, err := os.Stat(chosen.Dir); err != nil || !info.IsDir() {
			return fmt.Errorf("--resume %s: %s, where it ran, no longer exists (or is not a folder); Cursor resumes a session only in its folder", chosen.ID, chosen.Dir)
		}
		dir = chosen.Dir
		status.printf("resuming Cursor session %s in %s, where it ran", chosen.ID, relativeDir(project.Repo, dir))
	}

	s, err := startStreaming(ctx, o.streamOptions, project, chosen.ID, status, "Cursor", "entire stream "+cursorAgent)
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath, err := runLog(project.Repo, cursorAgent, chosen.ID)
	if err != nil {
		return err
	}
	err = launch(ctx, launchConfig{
		bin: bin, args: cursorArgs, dir: dir, in: in, out: out, errout: errout,
		agent: cursorBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := cursor.Follow(ctx, cfg, chosen, s.starter, end); err != nil {
				return fmt.Errorf("follow Cursor session %s: %w", chosen.ID, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo)
	return err
}

// attachCursor is runAttach for cursor:<id>.
func attachCursor(ctx context.Context, o streamOptions, ref, id string, errout io.Writer) error {
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := &statusWriter{w: errout, agent: "Cursor", program: cursorAgent}
	cfg, err := cursorConfig(project.Repo, status.line)
	if err != nil {
		return err
	}
	session, err := cursor.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := startStreaming(ctx, o, project, session.ID, status, "Cursor", "entire stream attach cursor:"+session.ID)
	if err != nil {
		return err
	}
	defer s.client.Close()
	if err := status.toSessionLog(project.Repo, session.ID); err != nil {
		return err
	}
	status.printf("attached to Cursor session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", session.ID, session.Dir)
	followCtx, cancel := untilFailed(ctx, s.client)
	err = cursor.Follow(followCtx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C, or streaming stopped for good
	cancel()
	stop()
	return endAttach(s, status, project.Repo, o.context, err, "follow Cursor session "+session.ID)
}

// cursorListed is the checkout's Cursor sessions, as rows.
func cursorListed(repo string) ([]listed, error) {
	cfg, err := cursorConfig(repo, nil)
	if err != nil {
		return nil, err
	}
	sessions, err := cursor.List(cfg)
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", cfg.ConfigDir, err)
	}
	rows := make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: cursorAgent + ":" + l.ID, id: l.ID, dir: l.Dir, modified: l.Modified, size: l.Size})
	}
	return rows, nil
}
