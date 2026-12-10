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
	Options   Options
	Project   *Checkout
	Agent     string // display name, e.g. "Claude", "Codex"
	Program   string // log file prefix, e.g. "claude", "codex"
	SessionID string
	Out       io.Writer
	Status    *Status
	Follow    func(ctx context.Context, s *Streaming, end <-chan struct{}) error
}

// Attach claims an existing session, prints its live link, and follows it in
// the foreground until ctx ends, Follow returns, or the process receives
// SIGINT, SIGTERM or SIGHUP. Stopping leaves the stream open on the server so
// attaching again (or resuming) picks up from the last ack without closing a
// session the agent may still be using.
func Attach(ctx context.Context, c AttachConfig) error {
	s, err := StartStreaming(ctx, c.Options, c.Project, c.SessionID, c.Status, "entire stream attach")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := RunLog(c.Project.Repo, c.Program, c.SessionID)
	if err != nil {
		return err
	}
	if err := c.Status.toLog(logPath); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	if c.Out != nil {
		fmt.Fprintf(c.Out, "entire stream: %s (%s)\n", s.Link(c.SessionID), c.Agent)
		fmt.Fprintln(c.Out, "entire stream: press Ctrl-C to stop (the session keeps running; attach again to resume)")
	}
	followCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)

	observed := make(chan error, 1)
	go func() { observed <- c.Follow(followCtx, s, nil) }()

	var followErr error
	select {
	case followErr = <-observed:
	case sig := <-signals:
		c.Status.Printf("%v: stopping the stream without closing it; attach again to resume", sig)
		cancel()
		followErr = <-observed
	case <-ctx.Done():
		cancel()
		followErr = <-observed
	}
	s.Client.Close()
	c.Status.Summary(s.Starter.Started(), c.Project.Repo)
	return followErr
}
