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
	"github.com/entireio/entire-stream/internal/livestream"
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
	s, err := startStreaming(ctx, o, project, id, status, "Claude", "entire stream attach claude:"+id)
	if err != nil {
		return err
	}
	defer s.client.Close()
	if err := status.toSessionLog(project.Repo, id); err != nil {
		return err
	}
	status.printf("attached to Claude session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", id, session.Dir)
	followCtx, cancel := untilFailed(ctx, s.client)
	err = claude.Follow(followCtx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C, or streaming stopped for good
	cancel()
	stop()
	return endAttach(s, status, project.Repo, o.context, err, "follow Claude session "+id)
}

// untilFailed is ctx, also cancelled once client stopped for good (its
// login refused): an attach then ends instead of waiting for Ctrl-C with
// nothing being sent.
func untilFailed(ctx context.Context, client *livestream.Client) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-client.Failed():
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// endAttach ends an attach whose Follow returned err (what names it): it
// closes the client, writes the summary, and returns the client's fatal
// error when streaming stopped for good (said once: the summary leaves it
// to the error), with a hint when no --context was given (contextFlag).
func endAttach(s *streaming, status *statusWriter, repo, contextFlag string, err error, what string) error {
	fatal := s.client.Fatal()
	s.client.Close()
	if fatal != nil {
		status.dropProblem(fatal.Error())
	}
	status.summary(s.starter.started(), repo)
	if fatal != nil {
		hint := ""
		if contextFlag == "" && errors.Is(fatal, livestream.ErrUnauthorized) {
			hint = " (no --context was given: the default login's token was sent)"
		}
		return fmt.Errorf("streaming stopped: %w%s", fatal, hint)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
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
	s, err := startStreaming(ctx, o, project, session.ID, status, "Pi", "entire stream attach pi:"+session.ID)
	if err != nil {
		return err
	}
	defer s.client.Close()
	if err := status.toSessionLog(project.Repo, session.ID); err != nil {
		return err
	}
	// id may be a prefix: name the session by its full ID from here on.
	status.printf("attached to Pi session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", session.ID, session.Dir)
	followCtx, cancel := untilFailed(ctx, s.client)
	err = pi.Follow(followCtx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C, or streaming stopped for good
	cancel()
	stop()
	return endAttach(s, status, project.Repo, o.context, err, "follow Pi session "+session.ID)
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
	s, err := startStreaming(ctx, o, project, session.ID, status, droidLabel, "entire stream attach droid:"+session.ID)
	if err != nil {
		return err
	}
	defer s.client.Close()
	if err := status.toSessionLog(project.Repo, session.ID); err != nil {
		return err
	}
	// id may be a prefix: name the session by its full ID from here on.
	status.printf("attached to Droid session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", session.ID, session.Dir)
	followCtx, cancel := untilFailed(ctx, s.client)
	err = droid.Follow(followCtx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C, or streaming stopped for good
	cancel()
	stop()
	return endAttach(s, status, project.Repo, o.context, err, "follow Droid session "+session.ID)
}
