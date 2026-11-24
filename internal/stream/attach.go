package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

// attachCmd is entire stream attach's name.
const attachCmd = "attach"

const attachUsage = "entire stream attach claude:<id>|pi:<id>|droid:<id>|cursor:<id>|codex:<id>|opencode:<id> [--context NAME]"

// attachAbout describes `entire stream attach` in its -h.
const attachAbout = `Streams a session that is already open, claude:<session-id>,
pi:<session-id>, droid:<session-id>, cursor:<session-id>,
codex:<session-id> or opencode:<session-id>, history first, then live,
until Ctrl-C. Ctrl-C leaves
the stream open: the next attach resumes it. Status goes to the session's
log, .entire/tmp/logs/<agent>-<session ID>.log; the terminal hears only of
problems. Get the reference from 'entire stream list'. A Codex session
(plain codex, codex exec, an IDE's or an app-server's) is followed through
its saved session files in Codex's home ($CODEX_HOME, else ~/.codex): each
step appears once it completes; codex's /status shows a session's ID. An
OpenCode session is exported with opencode (on PATH) as it changes.
`

// attachFlags defines `entire stream attach`'s flags on o.
func attachFlags(o *agentrun.Options, errout io.Writer) *flag.FlagSet {
	flags := agentrun.NewFlagSet("entire stream attach", attachUsage, attachAbout, errout)
	o.Define(flags)
	return flags
}

// parseAttachFlags reads the reference and the flags, in either order.
func parseAttachFlags(args []string, errout io.Writer) (o agentrun.Options, ref string, err error) {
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
		return o, "", errors.New("missing the session to attach: entire stream attach claude:<session-id>, pi:<session-id>, droid:<session-id>, cursor:<session-id>, codex:<session-id> or opencode:<session-id> ('entire stream list' shows them)")
	case len(rest) > 0:
		return o, "", fmt.Errorf("unexpected arguments %q: attach takes one session", rest)
	}
	return o, ref, nil
}

// parseRef reads an <agent>:<id> session reference: claude:<id>, pi:<id>,
// droid:<id>, cursor:<id>, codex:<id> or opencode:<id>.
func parseRef(ref string) (agent, id string, err error) {
	agent, id, ok := strings.Cut(ref, ":")
	if !strings.HasPrefix(ref, pi.Name+":") && !strings.HasPrefix(ref, droid.Name+":") && !strings.HasPrefix(ref, cursor.Name+":") && !strings.HasPrefix(ref, codex.Name+":") && !strings.HasPrefix(ref, opencode.Name+":") {
		if root, _, sub := strings.Cut(strings.TrimPrefix(ref, claude.Name+":"), ":agent:"); sub {
			return "", "", fmt.Errorf("%q is a subagent, which streams with its root session: entire stream attach claude:%s", ref, root)
		}
	}
	switch {
	case !ok:
		return "", "", fmt.Errorf("%q names no agent: use claude:%s, pi:%s, droid:%s, cursor:%s, codex:%s or opencode:%s", ref, ref, ref, ref, ref, ref, ref)
	case agent != claude.Name && agent != pi.Name && agent != droid.Name && agent != cursor.Name && agent != codex.Name && agent != opencode.Name:
		return "", "", fmt.Errorf("unknown agent %q in %q: use claude:<session-id>, pi:<session-id>, droid:<session-id>, cursor:<session-id>, codex:<session-id> or opencode:<session-id>", agent, ref)
	case id == "":
		return "", "", fmt.Errorf("missing the session ID: use %s:<session-id>", agent)
	}
	return agent, id, nil
}

// runAttach is `entire stream attach claude:<id>|pi:<id>|droid:<id>|cursor:<id>|codex:<id>|opencode:<id>`: it streams the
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
	case pi.Name:
		return pi.Attach(ctx, o, ref, id, errout)
	case droid.Name:
		return droid.Attach(ctx, o, ref, id, errout)
	case cursor.Name:
		return cursor.Attach(ctx, o, ref, id, errout)
	case codex.Name:
		return codex.Attach(ctx, o, ref, id, errout)
	case opencode.Name:
		return opencode.Attach(ctx, o, ref, id, errout)
	}
	return claude.Attach(ctx, o, ref, id, errout)
}
