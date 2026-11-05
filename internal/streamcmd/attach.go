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
		return o, "", errors.New("missing the session to attach: entire stream attach claude:<session-id>, pi:<session-id> or droid:<session-id> ('entire stream list' shows them)")
	case len(rest) > 0:
		return o, "", fmt.Errorf("unexpected arguments %q: attach takes one session", rest)
	}
	return o, ref, nil
}

// parseRef reads an <agent>:<id> session reference, e.g. claude:<id>.
func parseRef(ref string) (*agent, string, error) {
	name, id, ok := strings.Cut(ref, ":")
	if a := agentNamed(name); a == nil || a.program == "claude" {
		if root, _, sub := strings.Cut(strings.TrimPrefix(ref, "claude:"), ":agent:"); sub {
			return nil, "", fmt.Errorf("%q is a subagent, which streams with its root session: entire stream attach claude:%s", ref, root)
		}
	}
	a := agentNamed(name)
	switch {
	case !ok:
		return nil, "", fmt.Errorf("%q names no agent: use %s", ref, refsOf(ref))
	case a == nil:
		return nil, "", fmt.Errorf("unknown agent %q in %q: use %s", name, ref, refsOf("<session-id>"))
	case id == "":
		return nil, "", fmt.Errorf("missing the session ID: use %s:<session-id>", name)
	}
	return a, id, nil
}

// refsOf is id as each agent's reference: "claude:id, pi:id or droid:id".
func refsOf(id string) string {
	var refs []string
	for _, a := range agents {
		refs = append(refs, a.program+":"+id)
	}
	return strings.Join(refs[:len(refs)-1], ", ") + " or " + refs[len(refs)-1]
}

// runAttach is `entire stream attach <agent>:<id>`: it streams the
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
	a, id, err := parseRef(ref)
	if err != nil {
		return err
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := newStatusWriter(errout, a)
	agentSessions, err := a.open(project.Repo, status.line)
	if err != nil {
		return err
	}
	p, err := agentSessions.attach(id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := startStreaming(ctx, o, project, p.id, status, a.name)
	if err != nil {
		return err
	}
	defer s.client.Close()
	// id may be a prefix: name the session by its full ID from here on.
	status.printf("attached to %s session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", a.name, p.id, p.dir)
	err = p.follow(ctx, s.starter, nil) // no end signal: until Ctrl-C
	stop()
	s.client.Close()
	status.summary(s.starter.started(), project.Repo, "")
	if err != nil {
		return fmt.Errorf("follow %s session %s: %w", a.name, p.id, err)
	}
	return nil
}
