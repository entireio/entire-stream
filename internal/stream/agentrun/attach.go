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
	// Quit, when set, is closed with the follow's end at the first Ctrl-C:
	// the follow closes the session now rather than waiting on (Codex's
	// drain of a turn still running, which attach doesn't own). A follow
	// whose wind-down is short anyway leaves it nil.
	Quit chan struct{}
}

// Attach claims an existing session, prints its live link, and follows it in
// the foreground until ctx ends, Follow returns, or a signal stops it. As
// after a launched agent quits (windDown), the first Ctrl-C (SIGINT) closes
// the session: the follow's end closes (and Quit), its last lines are read,
// and session.close is sent and flushed; a Ctrl-C within InterruptGrace of
// it is the same press doubled. A later Ctrl-C, a SIGTERM or a SIGHUP
// (detached workers ignore SIGHUP) stops at once and leaves the stream open,
// so attaching again (or resuming) picks up from the last ack: what
// `/entire stream off` sends. With Options.EndOn (--end-on-stdin-eof), its
// EOF closes the session as that first Ctrl-C does: the plugin host's
// session ended, or the host died.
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
	var say func(string) // the detached worker's stdout is the startup pipe, gone after the link
	if c.Out != nil {
		if detached {
			fmt.Fprintf(c.Out, "ok %s (%s)\n", s.Link(c.SessionID), c.Agent)
		} else {
			say = func(msg string) { fmt.Fprintln(c.Out, "entire stream: "+msg) }
			fmt.Fprintf(c.Out, "entire stream: %s (%s)\n", s.Link(c.SessionID), c.Agent)
			fmt.Fprintln(c.Out, "entire stream: press Ctrl-C to close the session's stream (the agent keeps running); a second Ctrl-C stops at once and leaves it open to resume")
		}
	}
	followCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	signals := make(chan os.Signal, 4)
	if detached {
		ignoreDetachedSignals()
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	} else {
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	}
	defer signal.Stop(signals)

	var ended chan struct{} // nil, never closed, without --end-on-stdin-eof
	if c.Options.EndOn != nil {
		// The host gone, a write to its stdout must not end this process
		// before the session is closed.
		ignoreBrokenPipe()
		ended = make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, c.Options.EndOn) //nolint:errcheck // an error ends it as EOF does
			close(ended)
		}()
	}
	if ended != nil {
		go endWorkerWatch(ended, endWorkerFront(), cancel)
	}
	end := make(chan struct{})
	observed := make(chan error, 1)
	go func() { observed <- c.Follow(followCtx, s, end) }()
	windUp := func() {
		close(end)
		if c.Quit != nil {
			close(c.Quit)
		}
	}
	done := make(chan error, 1)
	go func() { done <- windDown(signals, ended, observed, time.Time{}, windUp, cancel, c.Status, say) }()
	var followErr error
	select {
	case followErr = <-done:
	case <-ctx.Done():
		cancel()
		followErr = <-done
	}
	s.Client.Close()
	c.Status.Summary(s.Starter.Started(), c.Project.Repo)
	return followErr
}

// endWorkerWatch stops the follow at once (cancel: the stream left open)
// when the close outlives endDeadline after stdin's end, and, in a front's
// worker, when the front dies with stdin still open (a plugin's kill after
// its wait: no one is left to stop the worker). The front dying after
// stdin's end is the host going: the close goes on.
func endWorkerWatch(ended <-chan struct{}, front *os.File, cancel func()) {
	frontGone := make(chan struct{})
	if front != nil {
		go func() {
			_, _ = io.Copy(io.Discard, front) //nolint:errcheck // an error is the front gone too
			close(frontGone)
		}()
	}
	select {
	case <-ended:
	case <-frontGone:
		select {
		case <-ended: // both at once: the host going
		default:
			cancel()
			return
		}
	}
	time.AfterFunc(endDeadline, cancel)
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
