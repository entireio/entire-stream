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
		return o, "", errors.New("missing the session to attach: entire stream attach claude:<session-id> ('entire stream list' shows them)")
	case len(rest) > 0:
		return o, "", fmt.Errorf("unexpected arguments %q: attach takes one session", rest)
	}
	return o, ref, nil
}

// parseRef reads an <agent>:<id> session reference; only claude: exists.
func parseRef(ref string) (string, error) {
	agent, id, ok := strings.Cut(ref, ":")
	if root, _, sub := strings.Cut(strings.TrimPrefix(ref, "claude:"), ":agent:"); sub {
		return "", fmt.Errorf("%q is a subagent, which streams with its root session: entire stream attach claude:%s", ref, root)
	}
	switch {
	case !ok:
		return "", fmt.Errorf("%q names no agent: use claude:%s", ref, ref)
	case agent != "claude":
		return "", fmt.Errorf("unknown agent %q in %q: only claude:<session-id> can be attached", agent, ref)
	case id == "":
		return "", errors.New("missing the session ID: use claude:<session-id>")
	}
	return id, nil
}

// runAttach is `entire stream attach claude:<id>`: it streams the session's
// history, then what it writes, until Ctrl-C (SIGINT) or SIGTERM, which
// stop streaming and leave the stream open.
func runAttach(ctx context.Context, args []string, errout io.Writer) error {
	o, ref, err := parseAttachFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream attach flags: %w", err)
	}
	id, err := parseRef(ref)
	if err != nil {
		return err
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
	s, err := startStreaming(ctx, o, project, status, "Claude")
	if err != nil {
		return err
	}
	defer s.client.Close()
	status.printf("attached to Claude session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", id, session.Dir)
	err = claude.Follow(ctx, cfg, session, s.starter, nil) // no end signal: until Ctrl-C
	stop()
	s.client.Close()
	status.summary(s.starter.started(), s.statePath, "")
	if err != nil {
		return fmt.Errorf("follow Claude session %s: %w", id, err)
	}
	return nil
}
