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
// its link, then the server's ack of its session, on stdout, and ignores
// SIGHUP and SIGPIPE.
const detachedEnv = "ENTIRE_STREAM_ATTACH_DETACHED"

// detachStartTimeout bounds how long DetachAttach waits for the background
// worker to claim the session and check credentials before killing it.
const detachStartTimeout = 60 * time.Second

// detachAckTimeout bounds how long DetachAttach then waits for the worker
// to report that the server has acked the session; past it, the worker
// keeps sending and retrying on its own.
const detachAckTimeout = 20 * time.Second

// detachedStreamingLine is what a detached worker writes on its startup
// pipe, after its ok line, once the server has acked the attached session.
const detachedStreamingLine = "streaming"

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
// SIGINT, SIGTERM or SIGHUP (detached workers ignore SIGHUP), or, detached,
// the attached session's stream ends for good before the server acked its
// content so far (LinkStarter.failed), which it returns. Stopping leaves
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
	if c.Out != nil {
		if detached {
			fmt.Fprintf(c.Out, "ok %s (%s)\n", s.Link(c.SessionID), c.Agent)
		} else {
			fmt.Fprintln(c.Out, StartingLine)
			fmt.Fprintf(c.Out, "entire stream: %s (%s)\n", s.Link(c.SessionID), c.Agent)
			fmt.Fprintln(c.Out, "entire stream: press Ctrl-C to stop (the session keeps running; attach again to resume)")
		}
	}
	// The live line names the link; streaming says the server has the
	// session's content so far. A detached worker writes
	// detachedStreamingLine on its startup pipe instead, which its parent
	// may have stopped reading by then: the write just fails (on Unix,
	// SIGPIPE is ignored). Nothing is printed once the run has stopped (its
	// summary is the last word).
	var outMu sync.Mutex
	stopped := false
	s.Starter.deliverID = c.SessionID
	s.Starter.delivered = func() {
		outMu.Lock()
		defer outMu.Unlock()
		if stopped {
			return
		}
		c.Status.Printf("streaming: the server has session %s so far", c.SessionID)
		switch {
		case c.Out == nil:
		case detached:
			_, _ = fmt.Fprintln(c.Out, detachedStreamingLine) // the parent may have stopped reading
		default:
			fmt.Fprintln(c.Out, StreamingLine)
		}
	}
	// A detached worker whose session's stream ended for good before any
	// ack stops, saying why: its parent (DetachAttach) reports that instead
	// of "still sending". Foreground attach goes on (follow-up 175).
	failed := make(chan error, 1)
	if detached {
		s.Starter.failed = func(err error) {
			select {
			case failed <- err:
			default:
			}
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
	case err := <-failed:
		if inner := errors.Unwrap(err); inner != nil {
			err = inner // without sessionsource's "flushing session" prefix
		}
		c.Status.Printf("not streaming session %s: %v", c.SessionID, err)
		cancel()
		if ferr := <-observed; ferr != nil && !errors.Is(ferr, context.Canceled) {
			c.Status.Printf("follow: %v", ferr)
		}
		followErr = err // the parent says whose and where
	}
	outMu.Lock()
	stopped = true
	outMu.Unlock()
	s.Client.Close()
	c.Status.Summary(s.Starter.Started(), c.Project.Repo)
	return followErr
}

// Foreground attach's stdout contract with the plugins. StartingLine comes
// first and says this build prints StreamingLine: a plugin that sees the
// live line without it (an older entire-stream) takes the live line as
// streaming. StreamingLine comes once, when the server has acked the
// attached session's content so far: the plugins' cue that the session is
// streaming rather than starting.
const (
	StartingLine  = "entire stream: starting (streaming follows once Entire has the session)"
	StreamingLine = "entire stream: streaming"
)

// DetachAttachConfig is what DetachAttach needs to start a detached
// `entire stream attach` worker and wait for its live link.
type DetachAttachConfig struct {
	Bin     string        // executable to run; defaults to os.Executable()
	Args    []string      // arguments for the detached worker (never including --detach)
	Out     io.Writer     // where the live link and stop instructions are printed
	Timeout time.Duration // startup timeout; defaults to detachStartTimeout
	// AckTimeout bounds the wait, after the link, for the server's ack of
	// the attached session's content so far; defaults to detachAckTimeout.
	AckTimeout time.Duration
}

// DetachAttach starts a detached copy of entire-stream, waits for it to
// report `ok <link>` or `error <why>` on stdout, prints the link, then
// waits (up to c.AckTimeout) for the worker's `streaming` line, the
// server's ack of the session, and prints whether the session is
// streaming or still being sent, with the PID and stop command. It returns
// without waiting for the worker to exit; a worker that exits before the
// ack is an error, with the reason it wrote if any. A cancel while starting
// kills the worker; once the link is printed, a cancel leaves it running
// (the user has its link and stop command) and says it is still sending.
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

	ackTimeout := c.AckTimeout
	if ackTimeout <= 0 {
		ackTimeout = detachAckTimeout
	}

	// The worker's lines, until its stdout closes (it exited) or we stop
	// reading; ended is closed then, with readErr set.
	lines := make(chan string)
	ended := make(chan struct{})
	stop := make(chan struct{})
	var readErr error
	defer func() {
		close(stop)
		_ = r.Close()
	}()
	go func() {
		defer close(ended)
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-stop:
				return
			}
		}
		readErr = sc.Err()
		if readErr == nil {
			readErr = io.EOF
		}
	}()

	abort := func() {
		_ = cmd.Process.Kill() //nolint:errcheck // best effort on timeout or cancellation
		_ = cmd.Wait()         //nolint:errcheck // reap the killed worker
	}

	startTimer := time.NewTimer(timeout)
	defer startTimer.Stop()
	var first string
	select {
	case first = <-lines:
	case <-ended:
		_ = cmd.Wait() //nolint:errcheck // reap the exited worker; readErr says why
		return fmt.Errorf("background stream did not start: %w", readErr)
	case <-startTimer.C:
		abort()
		return fmt.Errorf("background stream did not start within %v", timeout)
	case <-ctx.Done():
		abort()
		return ctx.Err() //nolint:wrapcheck // caller's cancellation
	}
	link, ok := strings.CutPrefix(first, "ok ")
	if !ok {
		_ = cmd.Wait() //nolint:errcheck // reap the exited worker; its error line is returned
		if msg, ok := strings.CutPrefix(first, "error "); ok {
			return errors.New(msg)
		}
		return fmt.Errorf("unexpected response from background stream: %q", first)
	}
	if c.Out != nil {
		fmt.Fprintf(c.Out, "entire stream: %s\n", link)
	}

	// The link is ready; the session is streaming once the server has
	// acked it. Past ackTimeout (or a cancel) the worker goes on alone.
	ackTimer := time.NewTimer(ackTimeout)
	defer ackTimer.Stop()
	var workerErr string
	for {
		select {
		case line := <-lines:
			if msg, ok := strings.CutPrefix(line, "error "); ok {
				workerErr = msg
				continue
			}
			if line != detachedStreamingLine {
				continue
			}
			if c.Out != nil {
				fmt.Fprintf(c.Out, "entire stream: streaming in the background (pid %d); to stop: %s\n", pid, stopHint(pid))
			}
			return nil
		case <-ended:
			_ = cmd.Wait() //nolint:errcheck // reap the exited worker
			if workerErr != "" {
				return fmt.Errorf("background stream (pid %d) stopped before Entire had the session: %s", pid, workerErr)
			}
			return fmt.Errorf("background stream (pid %d) stopped before Entire had the session; its log is in %s", pid, LogsDir)
		case <-ackTimer.C:
		case <-ctx.Done():
		}
		if c.Out != nil {
			fmt.Fprintf(c.Out, "entire stream: started in the background (pid %d), still sending the session to Entire (it keeps trying; its log in %s says when Entire has it, or why it stopped); to stop: %s\n", pid, LogsDir, stopHint(pid))
		}
		return nil
	}
}
