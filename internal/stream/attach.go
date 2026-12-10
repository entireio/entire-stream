package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

const (
	attachCmd   = "attach"
	attachUsage = "entire stream attach [--context NAME] [<agent>:<session-id>]"
)

// attachAbout describes `entire stream attach` in its -h.
const attachAbout = `Attaches to an already-running Claude, Pi, Droid, Cursor, Codex or
OpenCode session in this checkout and streams its transcript to Entire,
live, without launching or controlling the agent.

Run 'entire stream list --unstreamed' (or 'entire stream list') to find a
session's <agent>:<session-id> reference. With no reference given, attach
uses the caller's session environment variable when one is set
(CLAUDE_CODE_SESSION_ID, CODEX_THREAD_ID, OPENCODE_SESSION_ID,
PI_SESSION_ID or CURSOR_CONVERSATION_ID).

Press Ctrl-C to stop streaming without closing the session; attach again
to resume from the last acked event.

Examples:
  entire stream attach claude:<session-id>
  entire stream attach codex:<session-id>
  entire stream attach
`

// callerSessionEnvs maps the session-ID environment variables agents set
// in their shell tools (forwarded by the Entire CLI's plugin allowlist) to
// the agent command name that owns each variable.
var callerSessionEnvs = []struct {
	env   string
	agent string
}{
	{"CLAUDE_CODE_SESSION_ID", claude.Name},
	{"CODEX_THREAD_ID", codex.Name},
	{"OPENCODE_SESSION_ID", opencode.Name},
	{"PI_SESSION_ID", pi.Name},
	{"CURSOR_CONVERSATION_ID", cursor.Name},
}

func attachFromEnv() (agent, id string, err error) {
	var found []string
	for _, c := range callerSessionEnvs {
		if v := strings.TrimSpace(os.Getenv(c.env)); v != "" {
			agent, id = c.agent, v
			found = append(found, c.agent+":"+v+" ("+c.env+")")
		}
	}
	switch len(found) {
	case 1:
		return agent, id, nil
	case 0:
		return "", "", errors.New("missing <agent>:<session-id>: pass one from 'entire stream list --unstreamed' (e.g. entire stream attach claude:<session-id>)")
	default:
		return "", "", fmt.Errorf("multiple session environment variables are set (%s): pass an explicit <agent>:<session-id>", strings.Join(found, ", "))
	}
}

// runAttach is `entire stream attach`: follows an existing session in this
// checkout without launching or controlling its agent.
func runAttach(ctx context.Context, args []string, out, errout io.Writer) error {
	var o agentrun.Options
	flags := agentrun.NewFlagSet("entire stream attach", attachUsage, attachAbout, errout)
	o.Define(flags)
	pos, err := parseInterleaved(flags, args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream attach flags: %w", err)
	}
	var agentName, id string
	switch len(pos) {
	case 0:
		agentName, id, err = attachFromEnv()
		if err != nil {
			return err
		}
	case 1:
		agentName, id, err = parseRef(pos[0])
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("attach takes at most one <agent>:<session-id> reference, got %d", len(pos))
	}
	switch agentName {
	case claude.Name:
		return claude.Attach(ctx, o, id, out, errout)
	case codex.Name:
		return codex.Attach(ctx, o, id, out, errout)
	case opencode.Name:
		return opencode.Attach(ctx, o, id, out, errout)
	case pi.Name:
		return pi.Attach(ctx, o, id, out, errout)
	case droid.Name:
		return droid.Attach(ctx, o, id, out, errout)
	case cursor.Name:
		return cursor.Attach(ctx, o, id, out, errout)
	default:
		return fmt.Errorf("unknown agent %q", agentName)
	}
}
