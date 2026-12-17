package agentrun

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

// detachedEnv marks a child process started by DetachAttach so it reports
// startup readiness on stdout and ignores SIGHUP.
const detachedEnv = "ENTIRE_STREAM_ATTACH_DETACHED"

// detachStartTimeout bounds how long DetachAttach waits for the background
// worker to claim the session and check credentials before killing it.
const detachStartTimeout = 60 * time.Second

// IsDetached reports whether this process is a background worker started by
// DetachAttach.
func IsDetached() bool { return os.Getenv(detachedEnv) == "1" }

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
// SIGINT, SIGTERM or SIGHUP (detached workers ignore SIGHUP). Stopping leaves
// the stream open on the server so attaching again (or resuming) picks up
// from the last ack without closing a session the agent may still be using.
func Attach(ctx context.Context, c AttachConfig) error {
	detached := IsDetached()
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
	if c.Out != nil && c.Options.OnAttachStart == nil {
		if detached {
			fmt.Fprintf(c.Out, "ok %s (%s)\n", s.Link(c.SessionID), c.Agent)
		} else {
			fmt.Fprintf(c.Out, "entire stream: %s (%s)\n", s.Link(c.SessionID), c.Agent)
			fmt.Fprintln(c.Out, "entire stream: press Ctrl-C to stop (the session keeps running; attach again to resume)")
		}
	}
	followCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	signals := make(chan os.Signal, 2)
	if detached {
		ignoreDetachedSignals()
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	} else {
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	}
	defer signal.Stop(signals)

	var end chan struct{}
	if c.Options.OnAttachStart != nil {
		end = make(chan struct{})
	}
	observed := make(chan error, 1)
	go func() { observed <- c.Follow(followCtx, s, end) }()

	var onStart chan error
	if c.Options.OnAttachStart != nil {
		onStart = make(chan error, 1)
		go func() {
			onStart <- c.Options.OnAttachStart(followCtx, s, c.SessionID, c.Agent, c.Project.Repo, c.Status.Line, sync.OnceFunc(func() { close(end) }))
		}()
	}

	err = waitForAttach(ctx, cancel, signals, observed, onStart, end, c.Status)
	s.Client.Close()
	c.Status.Summary(s.Starter.Started(), c.Project.Repo)
	return err
}

// waitForAttach joins both goroutines before their shared client is closed.
// A bridge that signalled End gives Follow time to settle the transcript.
func waitForAttach(ctx context.Context, cancel context.CancelFunc, signals <-chan os.Signal, observed, onStart <-chan error, end <-chan struct{}, status *Status) error {
	var followErr error
	var startErr error
	select {
	case followErr = <-observed:
		cancel()
		if onStart != nil {
			startErr = <-onStart
		}
	case startErr = <-onStart:
		select {
		case <-end:
			select {
			case followErr = <-observed:
			case <-signals:
				cancel()
				followErr = <-observed
			case <-ctx.Done():
				cancel()
				followErr = <-observed
			}
		default:
			cancel()
			followErr = <-observed
		}
	case sig := <-signals:
		status.Printf("%v: stopping the stream without closing it; attach again to resume", sig)
		cancel()
		followErr = <-observed
		if onStart != nil {
			startErr = <-onStart
		}
	case <-ctx.Done():
		cancel()
		followErr = <-observed
		if onStart != nil {
			startErr = <-onStart
		}
	}
	if startErr != nil {
		return startErr
	}
	return followErr
}

// DetachAttachConfig is what DetachAttach needs to start a detached
// `entire stream attach` worker and wait for its live link.
type DetachAttachConfig struct {
	Bin     string        // executable to run; defaults to os.Executable()
	Args    []string      // arguments for the detached worker (never including --detach)
	Out     io.Writer     // where the live link and stop instructions are printed
	Timeout time.Duration // startup timeout; defaults to detachStartTimeout
}

// DetachAttach starts a detached copy of entire-stream, waits for it to
// report `ok <link>` or `error <why>` on stdout, prints the link and PID to
// c.Out, and returns without waiting for the worker to exit.
func DetachAttach(ctx context.Context, c DetachAttachConfig) error {
	bin := c.Bin
	if bin == "" {
		var err error
		bin, err = os.Executable()
		if err != nil {
			return fmt.Errorf("locate entire-stream executable: %w", err)
		}
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = detachStartTimeout
	}
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create startup pipe: %w", err)
	}
	cmd := exec.Command(bin, c.Args...) //nolint:gosec,noctx // detached worker outlives ctx; bin is this binary
	cmd.SysProcAttr = detachedAttr()
	cmd.Stdout = w
	cmd.Env = append(os.Environ(), detachedEnv+"=1")
	if err := cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		return fmt.Errorf("start background stream: %w", err)
	}
	_ = w.Close()
	pid := cmd.Process.Pid

	type result struct {
		line string
		err  error
	}
	got := make(chan result, 1)
	go func() {
		sc := bufio.NewScanner(r)
		if sc.Scan() {
			got <- result{line: sc.Text()}
			return
		}
		if err := sc.Err(); err != nil {
			got <- result{err: err}
			return
		}
		got <- result{err: io.EOF}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	abort := func() {
		_ = r.Close()
		_ = cmd.Process.Kill() //nolint:errcheck // best effort on timeout or cancellation
		_ = cmd.Wait()         //nolint:errcheck // reap the killed worker
	}

	select {
	case res := <-got:
		_ = r.Close()
		if res.err != nil {
			_ = cmd.Wait() //nolint:errcheck // reap the exited worker; res.err says why
			return fmt.Errorf("background stream did not start: %w", res.err)
		}
		if link, ok := strings.CutPrefix(res.line, "ok "); ok {
			if c.Out != nil {
				fmt.Fprintf(c.Out, "entire stream: %s\n", link)
				fmt.Fprintf(c.Out, "entire stream: streaming in the background (pid %d); to stop: %s\n", pid, stopHint(pid))
			}
			return nil
		}
		_ = cmd.Wait() //nolint:errcheck // reap the exited worker; its error line is returned
		if msg, ok := strings.CutPrefix(res.line, "error "); ok {
			return errors.New(msg)
		}
		return fmt.Errorf("unexpected response from background stream: %q", res.line)
	case <-timer.C:
		abort()
		return fmt.Errorf("background stream did not start within %v", timeout)
	case <-ctx.Done():
		abort()
		return ctx.Err() //nolint:wrapcheck // caller's cancellation
	}
}
