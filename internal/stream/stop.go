package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

const (
	stopCmd   = "stop"
	stopUsage = "entire stream stop [--close] <agent>:<session-id>"
)

// stopAbout describes `entire stream stop` in its -h.
const stopAbout = `Stops the 'entire stream attach' that streams a session in this checkout
(in the background or in another terminal), and waits for it to exit.

Without --close, the stream stops and stays open: attaching again resumes
it from the last acked event. With --close, the session's stream is closed,
as a Ctrl-C on attach does (not on Windows). A session a launched run
streams ('entire stream claude', ...) is left alone: Ctrl-C there.

Examples:
  entire stream stop claude:<session-id>
  entire stream stop --close opencode:<session-id>
`

// Waits for the attach to exit: a stop is prompt; a close reads the
// transcript's last lines (up to 5 s) and flushes them (up to 5 s).
const (
	stopWait  = 10 * time.Second
	closeWait = 20 * time.Second
)

// runStop stops the attach streaming the referenced session.
func runStop(ctx context.Context, args []string, out, errout io.Writer) error {
	var closing bool
	flags := agentrun.NewFlagSet("entire stream stop", stopUsage, stopAbout, errout)
	flags.BoolVar(&closing, "close", false, "close the session's stream instead of leaving it open")
	pos, err := parseInterleaved(flags, args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream stop flags: %w", err)
	}
	if len(pos) != 1 {
		return fmt.Errorf("stop takes one <agent>:<session-id> reference, got %d", len(pos))
	}
	agentName, id, err := parseRefFor(pos[0], "entire stream stop")
	if err != nil {
		return err
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return err
	}
	wait := stopWait
	if closing {
		wait = closeWait
	}
	h, opened, err := agentrun.StopAttach(project.Repo, agentName, id, closing, wait)
	if err != nil {
		return err
	}
	ref := agentName + ":" + id
	switch {
	case closing && !opened:
		_, err = fmt.Fprintf(out, "entire stream: stopped %s's attach (pid %d) before it streamed anything: no stream is open\n", ref, h.PID)
		return writeErr(err)
	case closing:
		_, err = fmt.Fprintf(out, "entire stream: closed %s's stream (attach, pid %d, has exited)\n", ref, h.PID)
	default:
		_, err = fmt.Fprintf(out, "entire stream: stopped streaming %s (attach, pid %d); the stream stays open: 'entire stream attach %s' resumes it\n", ref, h.PID, ref)
	}
	return writeErr(err)
}
