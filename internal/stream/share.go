package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

const (
	shareCmd   = "share"
	shareUsage = "entire stream share [--off] [--context NAME] <agent>:<session-id>"
)

// shareAbout describes `entire stream share` in its -h.
const shareAbout = `Shares a session this checkout streamed publicly, and prints its public
link; with --off, revokes that link. Anyone with the link can watch the
live session on Entire without signing in, and redaction is the only
filter between the transcript and them. Sharing again prints the same
link. Public sharing must be allowed for the repo (a public repo, or a
private one whose admin allowed it). Subagent sessions are not shared on
their own.

The session's stream state must be in this checkout, and the share goes to
the repo this checkout streams to. To share a session as it starts, pass
--share to the agent's command or to attach instead.

Examples:
  entire stream share claude:<session-id>
  entire stream share --off claude:<session-id>
`

// runShare is `entire stream share`: creates or revokes the public share
// of a session this checkout streamed.
func runShare(ctx context.Context, args []string, out, errout io.Writer) error {
	var o agentrun.Options
	var off bool
	flags := agentrun.NewFlagSet("entire stream share", shareUsage, shareAbout, errout)
	o.Define(flags)
	flags.BoolVar(&off, "off", false, "revoke the session's public link instead")
	pos, err := parseInterleaved(flags, args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream share flags: %w", err)
	}
	if len(pos) != 1 {
		return fmt.Errorf("share takes one <agent>:<session-id> reference, got %d: %s", len(pos), shareUsage)
	}
	agentName, id, err := parseRefFor(pos[0], "entire stream share")
	if err != nil {
		return err
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	return agentrun.ShareSession(ctx, o, project, agentName, id, off, out)
}
