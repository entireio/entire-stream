package streamcmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/droid"
	"github.com/entireio/entire-stream/internal/pi"
)

// attachFlags defines `entire stream attach`'s flags on o.
func attachFlags(o *streamOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire stream attach", attachUsage, attachAbout, errout)
	o.define(flags)
	return flags
}

// parseAttachFlags reads the reference and the flags, in either order.
func parseAttachFlags(args []string, errout io.Writer) (o streamOptions, ref string, err error) {
	flags := attachFlags(&o, errout)
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		ref, args = args[0], args[1:]
	}
	if err := flags.Parse(args); err != nil {
		return o, "", err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	rest := flags.Args()
	if ref == "" && len(rest) > 0 {
		ref, rest = rest[0], rest[1:]
	}
	switch {
	case ref == "":
		return o, "", errors.New("missing the session to attach: entire stream attach claude:<session-id>, pi:<session-id>, droid:<session-id> or cursor:<session-id> ('entire stream list' shows them)")
	case len(rest) > 0:
		return o, "", fmt.Errorf("unexpected arguments %q: attach takes one session", rest)
	}
	return o, ref, nil
}

// parseRef reads an <agent>:<id> session reference: claude:<id>, pi:<id>,
// droid:<id> or cursor:<id>.
func parseRef(ref string) (agent, id string, err error) {
	agent, id, ok := strings.Cut(ref, ":")
	if !strings.HasPrefix(ref, "pi:") && !strings.HasPrefix(ref, "droid:") && !strings.HasPrefix(ref, cursorAgent+":") {
		if root, _, sub := strings.Cut(strings.TrimPrefix(ref, "claude:"), ":agent:"); sub {
			return "", "", fmt.Errorf("%q is a subagent, which streams with its root session: entire stream attach claude:%s", ref, root)
		}
	}
	switch {
	case !ok:
		return "", "", fmt.Errorf("%q names no agent: use claude:%s, pi:%s, droid:%s or cursor:%s", ref, ref, ref, ref, ref)
	case agent != "claude" && agent != "pi" && agent != droidBinName && agent != cursorAgent:
		return "", "", fmt.Errorf("unknown agent %q in %q: use claude:<session-id>, pi:<session-id>, droid:<session-id> or cursor:<session-id>", agent, ref)
	case id == "":
		return "", "", fmt.Errorf("missing the session ID: use %s:<session-id>", agent)
	}
	return agent, id, nil
}

// runAttach is `entire stream attach claude:<id>|pi:<id>|droid:<id>|cursor:<id>`: it streams the
// session's history, then what it writes, until Ctrl-C (SIGINT) or SIGTERM,
// which stop streaming and leave the stream open.
func runAttach(ctx context.Context, args []string, errout io.Writer) error {
	o, ref, err := parseAttachFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream attach flags: %w", err)
	}
	agent, id, err := parseRef(ref)
	if err != nil {
		return err
	}
	switch agent {
	case "pi":
		return attachPi(ctx, o, ref, id, errout)
	case droidBinName:
		return attachDroid(ctx, o, ref, id, errout)
	case cursorAgent:
		return attachCursor(ctx, o, ref, id, errout)
	}
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	status := &statusWriter{w: errout, agent: "Claude", program: claudeBinName}
	cfg := claude.Config{Repo: project.Repo, ClaudeHome: home, Report: status.line}
	session, err := claude.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := startStreaming(ctx, o, project, id, status, "Claude")
	if err != nil {
		return err
	}
	defer s.client.Close()
	status.printf("attached to Claude session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", id, session.Dir)
	err = claude.Follow(ctx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C
	stop()
	s.client.Close()
	status.summary(s.starter.started(), project.Repo, "")
	if err != nil {
		return fmt.Errorf("follow Claude session %s: %w", id, err)
	}
	return nil
}

// attachPi is runAttach for pi:<id>.
func attachPi(ctx context.Context, o streamOptions, ref, id string, errout io.Writer) error {
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return err
	}
	status := &statusWriter{w: errout, agent: "Pi", program: piBinName}
	cfg := pi.Config{Repo: project.Repo, PiHome: home, Report: status.line}
	session, err := pi.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := startStreaming(ctx, o, project, session.ID, status, "Pi")
	if err != nil {
		return err
	}
	defer s.client.Close()
	// id may be a prefix: name the session by its full ID from here on.
	status.printf("attached to Pi session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", session.ID, session.Dir)
	err = pi.Follow(ctx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C
	stop()
	s.client.Close()
	status.summary(s.starter.started(), project.Repo, "")
	if err != nil {
		return fmt.Errorf("follow Pi session %s: %w", session.ID, err)
	}
	return nil
}

// attachDroid is runAttach for droid:<id>.
func attachDroid(ctx context.Context, o streamOptions, ref, id string, errout io.Writer) error {
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := droidHome(os.Getenv(droidHomeEnv))
	if err != nil {
		return err
	}
	status := &statusWriter{w: errout, agent: droidLabel, program: droidBinName}
	cfg := droid.Config{Repo: project.Repo, Home: home, Report: status.line}
	session, err := droid.Locate(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := startStreaming(ctx, o, project, session.ID, status, droidLabel)
	if err != nil {
		return err
	}
	defer s.client.Close()
	// id may be a prefix: name the session by its full ID from here on.
	status.printf("attached to Droid session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", session.ID, session.Dir)
	err = droid.Follow(ctx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C
	stop()
	s.client.Close()
	status.summary(s.starter.started(), project.Repo, "")
	if err != nil {
		return fmt.Errorf("follow Droid session %s: %w", session.ID, err)
	}
	return nil
}
