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
	attachUsage = "entire stream attach [--detach | --end-on-stdin-eof] [--context NAME] [<agent>:<session-id>]"
)

// attachAbout describes `entire stream attach` in its -h.
const attachAbout = `Attaches to an already-running Claude, Pi, Droid, Cursor, Codex or
OpenCode session in this checkout and streams its transcript to Entire,
live, without launching or controlling the agent. Attaching uploads the
whole session so far with built-in, repository, and user redaction rules
applied.

Run 'entire stream list --unstreamed' (or 'entire stream list') to find a
session's <agent>:<session-id> reference. With no reference given, attach
uses the caller's session environment variable when one is set
(CLAUDE_CODE_SESSION_ID, CODEX_THREAD_ID, OPENCODE_SESSION_ID,
PI_SESSION_ID or CURSOR_CONVERSATION_ID; Droid sets none, so pass
droid:<session-id> explicitly).

With --detach, starts streaming in the background, prints the live link
and stop command, and returns immediately (useful from inside an agent
session). Otherwise runs in the foreground. Because attach does not own the
agent process, it does not close the session's stream when the agent exits:
press Ctrl-C to close it (the agent keeps running). A second Ctrl-C, a
SIGTERM or the printed stop command stops at once and leaves the stream
open; attaching again resumes from the last acked event.

With --end-on-stdin-eof (for agent plugins that start attach), the end of
standard input closes the session's stream as Ctrl-C does: the plugin
closes it when the agent's session ends, and the system does when the
agent dies, so attach never outlives it. Not with --detach.

Examples:
  entire stream attach claude:<session-id>
  entire stream attach codex:<session-id>
  entire stream attach --detach
`

// callerSessionEnvs maps the session-ID environment variables agents set
// in their shell tools (forwarded by the Entire CLI's plugin allowlist) to
// the agent command name that owns each variable.
var callerSessionEnvs = []struct {
	env   string
	agent string
}{
	{claude.SessionEnv, claude.Name},
	{codex.SessionEnv, codex.Name},
	{opencode.SessionEnv, opencode.Name},
	{pi.SessionEnv, pi.Name},
	{cursor.SessionEnv, cursor.Name},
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
func runAttach(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	var o agentrun.Options
	var detach, endOnEOF bool
	flags := agentrun.NewFlagSet("entire stream attach", attachUsage, attachAbout, errout)
	o.Define(flags)
	flags.BoolVar(&detach, "detach", false, "run in the background, print the live link, and return")
	flags.BoolVar(&endOnEOF, "end-on-stdin-eof", false, "close the session's stream when standard input ends (for agent plugins)")
	pos, err := parseInterleaved(flags, args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream attach flags: %w", err)
	}
	if detach && endOnEOF {
		return errors.New("--end-on-stdin-eof is for a plugin holding attach's stdin; --detach leaves none: use one")
	}
	if endOnEOF {
		o.EndOn = in
	}
	var agentName, id string
	switch len(pos) {
	case 0:
		agentName, id, err = attachFromEnv()
		if err != nil {
			return err
		}
	case 1:
		agentName, id, err = parseRefFor(pos[0], "entire stream attach")
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("attach takes at most one <agent>:<session-id> reference, got %d", len(pos))
	}
	if endOnEOF {
		if handled, err := agentrun.EndOnEOFFront(in, out, errout); handled {
			return err
		}
	}
	if detach && !agentrun.IsDetached() {
		childArgs := []string{attachCmd}
		if o.Context != "" {
			childArgs = append(childArgs, "--context", o.Context)
		}
		childArgs = append(childArgs, agentName+":"+id)
		return agentrun.DetachAttach(ctx, agentrun.DetachAttachConfig{Args: childArgs, Out: out})
	}
	var runErr error
	switch agentName {
	case claude.Name:
		runErr = claude.Attach(ctx, o, id, out, errout)
	case codex.Name:
		runErr = codex.Attach(ctx, o, id, out, errout)
	case opencode.Name:
		runErr = opencode.Attach(ctx, o, id, out, errout)
	case pi.Name:
		runErr = pi.Attach(ctx, o, id, out, errout)
	case droid.Name:
		runErr = droid.Attach(ctx, o, id, out, errout)
	case cursor.Name:
		runErr = cursor.Attach(ctx, o, id, out, errout)
	default:
		runErr = fmt.Errorf("unknown agent %q", agentName)
	}
	agentrun.EndWorkerDone(runErr)
	if runErr != nil && agentrun.IsDetached() && out != nil {
		fmt.Fprintf(out, "error %s\n", strings.ReplaceAll(runErr.Error(), "\n", " "))
	}
	return runErr
}
