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
// `/entire stream off` sends. With Options.HostPID (--host-pid), that
// process's exit closes the session as that first Ctrl-C does: the plugin's
// host quit, crashed or was killed.
func Attach(ctx context.Context, c AttachConfig) error {
	detached := IsDetached()
	if pid := c.Options.HostPID; pid != 0 && !processRunning(pid) {
		return fmt.Errorf("--host-pid %d: no such process", pid)
	}
	s, err := StartStreaming(ctx, c.Options, c.Project, c.SessionID, c.Status, AttachHolder)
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
	// The signals before the link is out: a Ctrl-C may come at once. And a
	// request (`entire stream stop`) left for an earlier attach of this
	// session is cleared, so it doesn't stop this one.
	clearRequest(c.Project.Repo, c.SessionID)
	signals := make(chan os.Signal, 4)
	defer signal.Stop(signals)
	if detached {
		ignoreDetachedSignals()
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	} else {
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	}

	// The live line names the link; streaming says the server has the
	// session's content so far. A detached worker's stdout is closed once
	// its parent read the ok line, so only its log says so. Nothing is
	// printed once the run has stopped (its summary is the last word).
	var outMu sync.Mutex
	stopped := false
	var say func(string) // the detached worker's stdout is the startup pipe, gone after the link
	if c.Out != nil {
		if detached {
			fmt.Fprintf(c.Out, "ok %s (%s)\n", s.Link(c.SessionID), c.Agent)
		} else {
			say = func(msg string) {
				outMu.Lock()
				defer outMu.Unlock()
				fmt.Fprintln(c.Out, "entire stream: "+msg)
			}
			fmt.Fprintln(c.Out, StartingLine)
			fmt.Fprintf(c.Out, "entire stream: %s (%s)\n", s.Link(c.SessionID), c.Agent)
			fmt.Fprintln(c.Out, "entire stream: press Ctrl-C to close the session's stream (the agent keeps running); a second Ctrl-C stops at once and leaves it open to resume")
		}
	}
	s.Starter.deliverID = c.SessionID
	s.Starter.delivered = func() {
		outMu.Lock()
		defer outMu.Unlock()
		if stopped {
			return
		}
		c.Status.Printf("streaming: the server has session %s so far", c.SessionID)
		if c.Out != nil && !detached {
			fmt.Fprintln(c.Out, StreamingLine)
		}
	}
	followCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// ended closes at the first of: the host gone (--host-pid) or a close
	// request; either winds the session up as a first Ctrl-C does. A stop
	// request stops at once, the stream left open.
	ended := make(chan struct{})
	closing, stopping := watchRequests(followCtx, c.Project.Repo, c.SessionID, requestPoll)
	var hostGone <-chan struct{} // nil, never closed, without --host-pid
	if c.Options.HostPID > 0 {
		hostGone = watchHost(followCtx, c.Options.HostPID, hostPoll)
	}
	go func() {
		var why string
		select {
		case <-followCtx.Done():
			return
		case <-hostGone:
			why = "its host exited"
		case <-closing:
			why = "entire stream stop --close"
		case <-stopping:
			c.Status.Line("entire stream stop: stopping the stream without closing it")
			cancel()
			return
		}
		c.Status.Line(why + ":")
		close(ended)
		select {
		case <-followCtx.Done():
		case <-stopping:
			cancel()
		}
	}()
	go endBound(followCtx, ended, cancel)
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
	outMu.Lock()
	stopped = true
	outMu.Unlock()
	s.Client.Close()
	c.Status.resumer = "attaching again"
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
	Ref     string        // the session's <agent>:<id>, for the stop command printed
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
				fmt.Fprintf(c.Out, "entire stream: streaming in the background (pid %d); to stop: entire stream stop %s (--close: and close its stream)\n", pid, c.Ref)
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
