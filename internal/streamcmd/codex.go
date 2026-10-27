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

	"github.com/entireio/entire-stream/internal/codex"
)

// codexOptions are `entire stream codex`'s flags and the arguments after
// them, which go to codex.
type codexOptions struct {
	streamOptions

	args []string
}

// codexFlags defines `entire stream codex`'s flags on o.
func codexFlags(o *codexOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire stream codex", codexUsage, codexAbout, errout)
	o.define(flags) // streamOptions'
	return flags
}

func parseCodexFlags(args []string, errout io.Writer) (codexOptions, error) {
	var o codexOptions
	flags := codexFlags(&o, errout)
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// runCodex is `entire stream codex`: it runs codex in this terminal on
// Codex's app-server daemon and streams the session codex's arguments
// choose (chooseCodexSession) to entire-api, exiting with codex's exit code
// (an *ExitCodeError when it isn't 0).
func runCodex(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseCodexFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream codex flags: %w", err)
	}
	codexBin, err := exec.LookPath(codexBinName)
	if err != nil {
		return fmt.Errorf("find codex on PATH: %w", err)
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := &statusWriter{w: errout, agent: codex.AgentName, program: codexBinName}
	cfg := codex.Config{Repo: project.Repo, CodexBin: codexBin, Report: status.line}
	resolver := codexResolver{
		expect: func(dir string) (codex.Session, error) { return codex.Expect(ctx, cfg, dir) },
		locate: func(id string) (codex.Session, error) { return codex.Locate(ctx, cfg, id, true) },
		latest: func(dir string) (codex.Listed, error) { return codex.Latest(ctx, cfg, dir) },
	}
	dir := launchDir(project.Repo)
	session, codexArgs, err := chooseCodexSession(o.args, dir, resolver)
	if err != nil {
		return err
	}
	defer session.Close() // until Follow takes the connection over (closing twice is fine)
	if session.ID != "" && resolved(session.Dir) != resolved(dir) {
		status.printf("resuming Codex session %s in %s, where it ran", session.ID, relativeDir(project.Repo, session.Dir))
	}

	// The session's lock first, then codex. A new session has no ID until
	// Follow finds its thread: its stream claims it when it opens.
	s, err := startStreaming(ctx, o.streamOptions, project, session.ID, status, codex.AgentName)
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath := filepath.Join(project.Repo, statusLog)
	status.printf("status while codex runs: %s", logPath)
	err = launch(ctx, launchConfig{
		bin: codexBin, args: codexArgs, dir: session.Dir, in: in, out: out, errout: errout,
		agent: codexBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := codex.Follow(ctx, cfg, session, s.starter, end); err != nil {
				return fmt.Errorf("follow the Codex session: %w", err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, logPath)
	return err
}

// attachCodex is runAttach for codex:<id>: a thread loaded on Codex's
// daemon. It never starts the daemon.
func attachCodex(ctx context.Context, o streamOptions, ref, id string, errout io.Writer) error {
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := &statusWriter{w: errout, agent: codex.AgentName, program: codexBinName}
	cfg := codex.Config{Repo: project.Repo, CodexBin: codexBinName, Report: status.line}
	if lower := strings.ToLower(id); validCodexID(lower) {
		id = lower // Codex's IDs are lower case; accept them in any
	}
	session, err := codex.Locate(ctx, cfg, id, false)
	switch {
	case errors.Is(err, codex.ErrDaemonNotRunning):
		return fmt.Errorf("attach %s: %w; start a session with 'entire stream codex'", ref, err)
	case errors.Is(err, codex.ErrUnknownSession):
		return fmt.Errorf("attach %s: %w; a plain 'codex' session runs in-process, not on the daemon, so it isn't visible here", ref, err)
	case err != nil:
		return fmt.Errorf("attach %s: %w", ref, err)
	}
	loaded, err := codex.Loaded(ctx, session)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}
	if !loaded {
		return fmt.Errorf("%s isn't running on Codex's daemon: resume it in Codex first (only sessions started with 'entire stream codex' or 'codex --remote unix://' can be attached)", ref)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := startStreaming(ctx, o, project, id, status, codex.AgentName)
	if err != nil {
		return err
	}
	defer s.client.Close()
	status.printf("attached to Codex session %s (it runs in %s); Ctrl-C stops streaming and leaves the stream open", id, session.Dir)
	err = codex.Follow(ctx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C (the daemon sends none when the UI quits)
	stop()
	s.client.Close()
	status.summary(s.starter.started(), project.Repo, "")
	if err != nil {
		return fmt.Errorf("follow Codex session %s: %w", id, err)
	}
	return nil
}

// codexListed is the checkout's Codex threads, as rows (size unknown);
// ran is false when Codex was skipped. The daemon is never started:
// without it, Codex's sessions are skipped with a note, and without codex,
// quietly.
func codexListed(ctx context.Context, repo string, errout io.Writer) (rows []listed, ran bool, err error) {
	sessions, err := codex.List(ctx, codex.Config{Repo: repo, CodexBin: codexBinName,
		Report: func(msg string) { fmt.Fprintf(errout, "%s%s\n", statusPrefix, msg) }})
	switch {
	case errors.Is(err, codex.ErrNoCodex):
		return nil, false, nil
	case errors.Is(err, codex.ErrDaemonNotRunning):
		fmt.Fprintf(errout, "%sCodex: the daemon isn't running\n", statusPrefix)
		return nil, false, nil
	case err != nil:
		return nil, true, err //nolint:wrapcheck // codex's errors name Codex
	}
	rows = make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: "codex:" + l.ID, id: l.ID, dir: l.Dir, modified: l.Updated, size: -1})
	}
	return rows, true, nil
}
