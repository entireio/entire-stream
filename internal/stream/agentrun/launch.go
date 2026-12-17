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
	"runtime/debug"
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
	// Quit, when set, is closed at the first Ctrl-C after the agent exited
	// (past InterruptGrace): the follow winds up now rather than waiting on
	// (Codex's drain of a turn running in the background). A follow whose
	// wind-down is short anyway leaves it nil, and closes its session as it
	// would have.
	Quit   chan struct{}
	Status *Status
	Log    string // the session's status log; "" until its ID is known
}

// Launch runs the agent in this terminal and follows its session (c.follow).
// Ctrl-C reaches the agent from the terminal and is left to it; the first
// SIGTERM or SIGHUP is forwarded (on Windows, where a closed console, a
// logoff or a shutdown reads as SIGTERM, the console sends it to the agent
// itself), and a second one kills the agent. When the
// agent exits, the session's last lines are read, it is closed and flushed
// (c.follow's end), and the agent's exit code is returned. A Ctrl-C
// (SIGINT) during that wind-down winds the session up now (c.Quit; the
// terminal hears so) and a second one stops the streams at once, leaving
// them open for the next run; a Ctrl-C within InterruptGrace of the exit,
// or of that first one, is the same press doubled, and is ignored. A
// SIGTERM or SIGHUP stops the streams at once, leaving them open: whoever
// sent it (`entire` forwards one) kills this process a few seconds later.
// A panic in c.follow stops the streams, not this process (follow): the
// agent runs on, unobserved, and this process waits for it as usual.
func Launch(ctx context.Context, c LaunchConfig) error {
	cmd := exec.CommandContext(context.WithoutCancel(ctx), c.Bin, c.Args...) //nolint:gosec // the user's agent and arguments
	if err := prepareAgent(cmd); err != nil {
		return fmt.Errorf("run %s: %w", c.Program, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	end := make(chan struct{})
	observed := make(chan error, 1)
	go func() { observed <- follow(ctx, end, c) }()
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
	cmd.Stdin, cmd.Stdout, cmd.Stderr = c.In, c.Out, c.Errout
	// Status goes to the session's log, never to the terminal (the agent's
	// TUI from now until it exits).
	if c.Log != "" { // else a new Pi or Droid session's, opened once its ID is known
		if err := c.Status.toLog(c.Log); err != nil {
			return abandon(fmt.Errorf("the status log: %w", err))
		}
	}
	if err := cmd.Start(); err != nil {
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
	if observed != nil {
		windUp := func() {
			if c.Quit != nil {
				close(c.Quit)
			}
		}
		say := func(msg string) { fmt.Fprintln(c.Errout, msg) } // the agent's TUI is gone
		if err := windDown(signals, nil, observed, time.Now(), windUp, cancel, c.Status, say); err != nil {
			c.Status.Printf("%v", err)
		}
	}
	return exitCode(c.Program, waitErr)
}

// follow is c.Follow with a panic in it turned into its error, the stack
// written to the session's log: the agent, this process's child, then runs
// on unobserved until it exits, as after any error that stops the follow,
// rather than outliving a crashed entire stream without its parent. A panic
// in a goroutine c.Follow started still ends this process; its stack goes
// to the log too (Status sets the crash output).
func follow(ctx context.Context, end <-chan struct{}, c LaunchConfig) (err error) {
	defer func() {
		if r := recover(); r != nil {
			c.Status.Printf("panic while following the %s session: %v\n%s", c.Program, r, debug.Stack())
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return c.Follow(ctx, end)
}

// windDown waits for the follow's end (observed), taking signals as the
// session's stream winds down. The first Ctrl-C (SIGINT) past graceFrom +
// InterruptGrace winds it up now (windUp: for Attach, closing the follow's
// end; for Launch, Quit) and says so in the session's log and on the
// terminal (say, when set);
// a Ctrl-C within InterruptGrace of graceFrom, or of that first one, is
// the same press doubled, and is ignored. A later Ctrl-C, a SIGTERM or a
// SIGHUP stops the streams at once (cancel), leaving them open for the
// next run. ended closing (Attach's --host-pid: the plugin's host quit,
// crashed or was killed) winds it up as that first Ctrl-C does;
// nil never closes. It returns the follow's error.
func windDown(signals <-chan os.Signal, ended <-chan struct{}, observed <-chan error, graceFrom time.Time, windUp, cancel func(), status *Status, say func(string)) error {
	var closingAt time.Time // the first Ctrl-C past the grace, or ended
	for {
		select {
		case err := <-observed:
			return err
		case <-ended:
			ended = nil
			if closingAt.IsZero() {
				closingAt = time.Now()
				msg := "its host exited: winding up the session's stream"
				status.Line(msg)
				if say != nil {
					say(msg)
				}
				windUp()
			}
		case sig := <-signals:
			if closeRequest != nil && sig == closeRequest {
				// `entire stream stop --close`: close, once; a close
				// already running goes on, never left open.
				if closingAt.IsZero() {
					closingAt = time.Now()
					msg := "entire stream stop --close: winding up the session's stream"
					status.Line(msg)
					if say != nil {
						say(msg)
					}
					windUp()
				}
				continue
			}
			if sig == os.Interrupt && time.Since(graceFrom) < InterruptGrace {
				continue // the Ctrl-C that quit the agent, pressed twice
			}
			if sig == os.Interrupt && closingAt.IsZero() {
				// Whoever presses it is done with the session: wind it up
				// now, so that it doesn't show live with nothing following
				// it.
				closingAt = time.Now()
				msg := fmt.Sprintf("Ctrl-C: winding up the session's stream (a Ctrl-C more than %v from now stops at once and leaves it open)", InterruptGrace)
				status.Line(msg)
				if say != nil {
					say(msg)
				}
				windUp()
				continue
			}
			if sig == os.Interrupt && time.Since(closingAt) < InterruptGrace {
				continue // the same press, doubled from habit
			}
			// Stop streaming now rather than after the settle and the
			// final flush. The follow only stops the streams.
			status.Printf("%v: stopping the streams without closing them; the next run resumes them", sig)
			cancel()
		}
	}
}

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
