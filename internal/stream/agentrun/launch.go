package agentrun

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

// ExitCodeError carries the exit code of the agent `entire stream claude`,
// `entire stream pi`, `entire stream droid`, `entire stream cursor` or
// `entire stream codex` ran, so the command exits with it. It is never 0.
type ExitCodeError struct {
	Code  int
	Agent string // the program that exited, "claude", "pi", "droid", "cursor-agent", "codex" or "opencode"
}

func (e *ExitCodeError) Error() string {
	return fmt.Sprintf("%s exited with status %d", e.Agent, e.Code)
}

// LaunchConfig is what launch needs.
type LaunchConfig struct {
	Bin         string
	Args        []string // the agent's, e.g. chosen by chooseSession
	Dir         string   // the agent's working directory
	Env         []string // set in the agent's environment, over this process's
	In          io.Reader
	Out, Errout io.Writer
	Program     string                                               // the program run, for messages: "claude", "pi"
	Follow      func(ctx context.Context, end <-chan struct{}) error // follows its session until ctx ends or end closes
	Inbox       Inbox                                                // nil: the agent runs on the user's terminal; else typed into, closed when the agent exits
	Status      *Status
	Log         string // the session's status log; "" until its ID is known
}

// Launch runs the agent in this terminal and follows its session (c.follow).
// Ctrl-C reaches the agent from the terminal and is left to it; the first
// SIGTERM or SIGHUP is forwarded (on Windows, where a closed console, a
// logoff or a shutdown reads as SIGTERM, the console sends it to the agent
// itself), and a second one kills the agent. When the
// agent exits, the session's last lines are read, it is closed and flushed
// (c.follow's end), and the agent's exit code is returned. A SIGTERM or
// SIGHUP during that wind-down stops the streams at once, leaving them
// open for the next run, and so does a Ctrl-C (SIGINT) after the first
// InterruptGrace: one sooner is the rest of the Ctrl-C presses that quit
// the agent, and the session is closed as usual.
func Launch(ctx context.Context, c LaunchConfig) error {
	cmd := exec.CommandContext(context.WithoutCancel(ctx), c.Bin, c.Args...) //nolint:gosec // the user's agent and arguments
	if err := prepareAgent(cmd); err != nil {
		return fmt.Errorf("run %s: %w", c.Program, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	end := make(chan struct{})
	observed := make(chan error, 1)
	go func() { observed <- c.Follow(ctx, end) }()
	// abandon stops following and waits for it, for a return before the
	// agent ran: the caller closes the client and writes the summary next.
	abandon := func(err error) error {
		cancel()
		<-observed //nolint:errcheck // the start's error is the one to report
		return err
	}

	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	cmd.Dir = c.Dir
	// The agent's own commands (list --live) tell its sessions by this run's
	// ID; an ENTIRE_STREAM_SELF the agent was given is replaced, the last of
	// a name winning.
	cmd.Env = append(append(os.Environ(), c.Env...), SelfEnv+"="+selfValue(c.Status.checkout()))
	// Status goes to the session's log, never to the terminal (the agent's
	// TUI from now until it exits).
	if c.Log != "" { // else a new Pi or Droid session's, opened once its ID is known
		if err := c.Status.toLog(c.Log); err != nil {
			return abandon(fmt.Errorf("the status log: %w", err))
		}
	}
	if c.Inbox != nil {
		defer c.Inbox.Close() // closed when the agent exits; this is for an early return
	}
	inboxCtx, stopInbox := context.WithCancel(ctx)
	defer stopInbox()
	closeTTY, err := startOnInbox(inboxCtx, cmd, c)
	if errors.Is(err, errNoInbox) {
		cmd.Stdin, cmd.Stdout, cmd.Stderr = c.In, c.Out, c.Errout
		err = cmd.Start()
	}
	if err != nil {
		return abandon(fmt.Errorf("start %s: %w", c.Program, err))
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	var waitErr error
	forwarded := false
	for running := true; running; {
		select {
		case waitErr = <-exited:
			running = false
			stopInbox()
			if c.Inbox != nil {
				if err := c.Inbox.Close(); err != nil {
					c.Status.Printf("%v", err)
				}
			}
			if closeTTY != nil {
				closeTTY() // the terminal is the user's again, for the wind-down
			}
		case sig := <-signals:
			switch {
			case sig == os.Interrupt: // Ctrl-C reached the agent from the terminal
			case !forwarded:
				forwarded = true
				forwardSignal(cmd.Process, sig)
			default:
				// The agent ignored the first one: whoever sent them wants it gone.
				c.Status.Printf("%v again: killing %s", sig, c.Program)
				_ = cmd.Process.Kill() //nolint:errcheck // the agent may have exited already
			}
		case err := <-observed:
			c.Status.Printf("streaming stopped: %v; %s keeps running unobserved", err, c.Program)
			observed = nil
		}
	}
	close(end)
	exitedAt := time.Now()
	for observed != nil {
		select {
		case err := <-observed:
			if err != nil {
				c.Status.Printf("%v", err)
			}
			observed = nil
		case sig := <-signals:
			if sig == os.Interrupt && time.Since(exitedAt) < InterruptGrace {
				continue // the Ctrl-C that quit the agent, pressed twice
			}
			// The agent has exited: stop streaming now rather than after the
			// settle and the final flush. c.follow only stops the streams.
			c.Status.Printf("%v: stopping the streams without closing them; the next run resumes them", sig)
			cancel()
		}
	}
	return exitCode(c.Program, waitErr)
}

// startOnInbox, with c.Inbox, starts cmd on a pseudo-terminal in front of
// c's terminal (agentTTY), which types each message c.Inbox gives into the
// agent until ctx ends, and returns its Close. It returns errNoInbox, cmd
// not started, without c.Inbox or a terminal to stand in front of
// (reported).
func startOnInbox(ctx context.Context, cmd *exec.Cmd, c LaunchConfig) (func(), error) {
	if c.Inbox == nil {
		return nil, errNoInbox
	}
	tty, err := startInTTY(cmd, c.In, c.Out)
	if errors.Is(err, errNotTerminal) {
		c.Status.Printf("inbox: %v; running %s without it", err, c.Program)
		// Senders are refused rather than left waiting for a reader.
		if err := c.Inbox.Close(); err != nil {
			c.Status.Printf("%v", err)
		}
		return nil, errNoInbox
	}
	if err != nil {
		return nil, err
	}
	messages := c.Inbox.Messages()
	go func() {
		for {
			select {
			case text := <-messages:
				tty.Type(text)
				c.Status.Printf("inbox: typed a message (%d bytes) into %s", len(text), c.Program)
			case <-ctx.Done():
				return
			}
		}
	}()
	return tty.Close, nil
}

var errNoInbox = errors.New("no inbox")

// InterruptGrace is how long after the agent exits a Ctrl-C is taken for
// one of those that quit it, not a request to stop streaming.
const InterruptGrace = 2 * time.Second

// LaunchDir is where claude runs: this process's directory when it is in
// the checkout, else the checkout root.
func LaunchDir(repo string) string {
	wd, err := os.Getwd()
	if err != nil {
		return repo
	}
	for _, d := range []string{wd, Resolved(wd)} {
		if rel, err := filepath.Rel(repo, d); err == nil && filepath.IsLocal(rel) {
			return d
		}
	}
	return repo
}

func Resolved(path string) string {
	if r, err := filepath.EvalSymlinks(path); err == nil {
		return r
	}
	return path
}

// NewSessionID is a random (version 4) UUID, as claude's --session-id needs.
func NewSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate a session ID: %w", err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
}

// exitCode turns the agent's Wait result into the command's result: nil for
// status 0, an *ExitCodeError otherwise (128+N when a signal killed it).
func exitCode(agent string, err error) error {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		if err != nil {
			return fmt.Errorf("run %s: %w", agent, err)
		}
		return nil
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return &ExitCodeError{Code: 128 + int(ws.Signal()), Agent: agent}
	}
	return &ExitCodeError{Code: exit.ExitCode(), Agent: agent}
}
