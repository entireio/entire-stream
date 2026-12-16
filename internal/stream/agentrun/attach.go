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

// maxDetachNotes bounds the "note" lines read from a detached worker.
const maxDetachNotes = 16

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
	// --share's outcome: printed with the link in the foreground; a
	// detached worker waits for it (shareWait) and reports it before "ok".
	var shared chan []string
	if s.sharer != nil {
		if detached {
			shared = make(chan []string, 1)
		}
		s.sharer.setDeliver(func(id string, lines []string) {
			for _, l := range lines {
				c.Status.Line(l)
			}
			switch {
			case shared != nil && id == c.SessionID:
				select {
				case shared <- lines:
				default:
				}
			case !detached && c.Out != nil:
				for _, l := range lines {
					fmt.Fprintf(c.Out, "entire stream: %s\n", l)
				}
			}
		})
	}
	if c.Out != nil && !detached {
		fmt.Fprintf(c.Out, "entire stream: %s (%s)\n", s.Link(c.SessionID), c.Agent)
		fmt.Fprintln(c.Out, "entire stream: press Ctrl-C to stop (the session keeps running; attach again to resume)")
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

	if detached {
		if ended, early := reportDetached(c, s, shared, observed); ended {
			observed <- early // the follow ended while the worker waited for its link
		}
	}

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

// reportDetached is a detached worker's report that it started, on c.Out:
// with --share (shared), first a "note <line>" per line of the share's
// outcome, once it is known or shareWait passed, then "ok <link>
// (<agent>)". ended is set, with the follow's result, when the follow
// ended while it waited.
func reportDetached(c AttachConfig, s *Streaming, shared <-chan []string, observed <-chan error) (ended bool, followErr error) {
	var notes []string
	if shared != nil {
		timer := time.NewTimer(shareWait)
		defer timer.Stop()
		select {
		case notes = <-shared:
		case <-timer.C:
			notes = []string{"Public link: not known yet (the server hasn't acknowledged the session); it will be in the log, " + c.Status.logFile()}
		case followErr = <-observed:
			ended = true
			select {
			case notes = <-shared:
			default:
			}
		}
	}
	if c.Out != nil {
		for _, n := range notes {
			fmt.Fprintf(c.Out, "note %s\n", strings.ReplaceAll(n, "\n", " "))
		}
		fmt.Fprintf(c.Out, "ok %s (%s)\n", s.Link(c.SessionID), c.Agent)
	}
	return ended, followErr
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
		line  string
		notes []string // the worker's "note" lines before it
		err   error
	}
	got := make(chan result, 1)
	go func() {
		sc := bufio.NewScanner(r)
		var notes []string
		for sc.Scan() {
			if note, ok := strings.CutPrefix(sc.Text(), "note "); ok && len(notes) < maxDetachNotes {
				notes = append(notes, note)
				continue
			}
			got <- result{line: sc.Text(), notes: notes}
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
				for _, n := range res.notes {
					fmt.Fprintf(c.Out, "entire stream: %s\n", n)
				}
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
