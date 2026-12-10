package agentrun

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// AttachConfig is what Attach needs to follow an already-running session
// without launching or controlling its agent.
type AttachConfig struct {
	Agent     string // display name, e.g. "Claude", "Codex"
	SessionID string
	Link      string // live link line from Streaming.Link
	Out       io.Writer
	Follow    func(ctx context.Context, end <-chan struct{}) error
	Status    *Status
	Log       string // the session's status log
}

// Attach follows an already-running session in the foreground until ctx ends,
// Follow returns, or the process receives SIGINT, SIGTERM or SIGHUP. Stopping
// leaves the stream open on the server so attaching again (or resuming) picks
// up from the last ack without closing a session the agent may still be using.
func Attach(ctx context.Context, c AttachConfig) error {
	if c.Log != "" {
		if err := c.Status.toLog(c.Log); err != nil {
			return fmt.Errorf("the status log: %w", err)
		}
	}
	if c.Out != nil {
		fmt.Fprintf(c.Out, "Streaming %s session (%s) to Entire: %s\n", c.Agent, c.SessionID, c.Link)
		fmt.Fprintln(c.Out, "Press Ctrl-C to stop streaming (the session keeps running; attach again to resume).")
	}
	followCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)

	observed := make(chan error, 1)
	go func() { observed <- c.Follow(followCtx, nil) }()

	select {
	case err := <-observed:
		return err
	case sig := <-signals:
		c.Status.Printf("%v: stopping the stream without closing it; attach again to resume", sig)
		cancel()
		return <-observed
	case <-ctx.Done():
		cancel()
		return <-observed
	}
}
