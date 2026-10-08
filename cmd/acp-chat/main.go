// Command acp-chat is a terminal chat client that spawns an ACP agent over
// stdio and mirrors the live session to an ACP debug server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/acpchat"
	"github.com/entireio/entire-stream/internal/acpclient"
)

const (
	shutdownTimeout = 5 * time.Second
	quitWindow      = 2 * time.Second
	// quitWatchdog is how long a quit may take to reach shutdown before the
	// agent is killed anyway: longer than one mirror post (5 s), which a
	// turn ending on quit may still be waiting for.
	quitWatchdog = 10 * time.Second
	// closeTimeout bounds closing the mirror (its DELETE), also when a
	// signal hurried the shutdown: the debug server should still learn
	// the connection is gone.
	closeTimeout    = time.Second
	exitInterrupted = 130
)

func main() { os.Exit(realMain()) }

func realMain() int {
	server := flag.String("server", "http://127.0.0.1:8787/acp", "ACP server URL to mirror the session to (empty disables mirroring)")
	agent := flag.String("agent", "npx -y @agentclientprotocol/claude-agent-acp", "agent command; split on whitespace, quoting is not supported")
	cwd := flag.String("cwd", "", "agent working directory (default: a new temp directory, removed on exit)")
	handle := flag.String("as", defaultHandle(), "handle to chat as")
	ask := flag.Bool("ask", false, "ask before granting agent permission requests")
	resume := flag.String("resume", "", "resume this agent session (session/resume) instead of starting one; see /sessions")
	load := flag.String("load", "", "load this agent session (session/load: the agent replays its history) instead of starting one")
	auth := flag.String("auth", "", "log in with this auth method (an id the agent offers) before opening the session; without it acp-chat asks if the agent needs a login")
	var settings []acpchat.Setting
	flag.Func("model", "start the session with this model (same as --set model=VALUE)", func(v string) error {
		settings = append(settings, acpchat.Setting{ID: "model", Value: v})
		return nil
	})
	flag.Func("set", "start the session with setting `ID=VALUE` (repeatable; see /config)", func(v string) error {
		id, value, ok := strings.Cut(v, "=")
		if !ok || id == "" {
			return errors.New("want ID=VALUE")
		}
		settings = append(settings, acpchat.Setting{ID: id, Value: value})
		return nil
	})
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %v\n", flag.Args())
		flag.Usage()
		return 2
	}
	if *resume != "" && *load != "" {
		fmt.Fprintln(os.Stderr, "acp-chat: use --resume or --load, not both")
		return 2
	}
	argv := strings.Fields(*agent)
	if len(argv) == 0 {
		fmt.Fprintln(os.Stderr, "acp-chat: --agent is empty")
		return 2
	}
	if *cwd == "" {
		dir, err := os.MkdirTemp("", "acp-chat-")
		if err != nil {
			fmt.Fprintf(os.Stderr, "acp-chat: %v\n", err)
			return 1
		}
		defer os.RemoveAll(dir)
		*cwd = dir
	}
	fmt.Printf("agent working directory: %s\n", *cwd)

	return run(argv, acpchat.Options{
		In: os.Stdin, Out: os.Stdout, Server: *server, Cwd: *cwd, Handle: *handle, Ask: *ask,
		Resume: *resume, Load: *load, Interactive: isTerminal(os.Stdin),
		Auth: *auth, Settings: settings, AgentCommand: agentProgram(argv),
	})
}

// isTerminal reports whether f is a terminal (a person typing), not a pipe
// or file.
func isTerminal(f *os.File) bool {
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}

// agentProgram names the agent's program from its command: the package a
// runner such as npx starts, else the executable's name.
func agentProgram(argv []string) string {
	switch filepath.Base(argv[0]) {
	case "npx", "bunx", "uvx", "pnpx":
		args := argv[1:]
		for i := 0; i < len(args); i++ {
			switch a := args[i]; {
			case a == "-p" || a == "--package" || a == "--from" || a == "--with":
				i++ // the flag's value names a package to install, not the agent
			case !strings.HasPrefix(a, "-"):
				return a
			}
		}
	}
	return filepath.Base(argv[0])
}

func defaultHandle() string {
	if u := os.Getenv("USER"); u != "" {
		return u
	}
	return "user"
}

func run(argv []string, opts acpchat.Options) int {
	// agentCtx owns the agent process (cancelling it kills the process group);
	// runCtx only ends the chat loop.
	agentCtx, killAgent := context.WithCancel(context.Background())
	defer killAgent()
	runCtx, quit := context.WithCancel(agentCtx)
	defer quit()

	// The agent's stderr still reaches ours; its end is kept for failure
	// reports to the debug server, which wait briefly for its last words.
	tail := &acpchat.StderrTail{}
	stderr, err := tail.Pipe(os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "acp-chat: %v\n", err)
		return 1
	}
	opts.Stderr = tail.Settled
	chat := acpchat.New(opts)
	conn, cmd, err := acpclient.SpawnStderr(agentCtx, chat, stderr, argv[0], argv[1:]...)
	stderr.Close() // the agent has its own copy
	if err != nil {
		fmt.Fprintf(os.Stderr, "acp-chat: starting agent %q: %v%s\n", argv[0], err, startHint(argv[0], err))
		return 1
	}

	var interrupted, shutdownStarted atomic.Bool
	// hurry ends the shutdown's waits (for the agent to exit, for the mirror).
	hurryCtx, hurry := context.WithCancel(context.Background())
	defer hurry()
	// force kills the agent's process group at once, without waiting for
	// the chat to wind down: Run may be stuck (a write to a stalled stdout
	// or to an agent that stopped reading), and dying (kill -9 is all the
	// user would have left) would leave the agent running. If we still have
	// not exited shutdownTimeout later, exit anyway.
	var forceOnce sync.Once
	force := func() {
		interrupted.Store(true)
		hurry()
		killAgent()
		acpclient.KillGroup(cmd)
		forceOnce.Do(func() {
			// os.Exit skips deferred cleanup (a temp --cwd stays behind);
			// it only runs when the chat is stuck past killing the agent.
			time.AfterFunc(shutdownTimeout, func() {
				fmt.Fprintln(os.Stderr, "acp-chat: still stuck after killing the agent; exiting")
				os.Exit(exitInterrupted)
			})
		})
	}
	sigs := make(chan os.Signal, 4)
	// A closed output (SIGPIPE on stdout/stderr) must not kill us outright:
	// the agent runs in its own process group, which only our shutdown
	// kills, so dying here would leave it running. Writes just fail.
	signal.Ignore(syscall.SIGPIPE)
	// The same goes for every signal below: we handle them until we exit.
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT)
	defer signal.Stop(sigs)
	go func() {
		var last time.Time
		for sig := range sigs {
			switch {
			case runCtx.Err() != nil:
				// Already quitting or shutting down (after /quit, say):
				// stop waiting and kill the agent now.
				force()
			case sig != os.Interrupt || (!last.IsZero() && time.Since(last) < quitWindow):
				// SIGTERM, SIGQUIT, SIGHUP (the terminal closed), or Ctrl-C
				// twice within quitWindow: quit. If the chat does not reach
				// shutdown within quitWatchdog, force it.
				interrupted.Store(true)
				quit()
				time.AfterFunc(quitWatchdog, func() {
					select {
					case <-hurryCtx.Done():
					default:
						if !shutdownStarted.Load() {
							force()
						}
					}
				})
			default:
				// Ctrl-C: cancel the running turn. Cancel may block (it
				// writes to the agent and the mirror), and this loop must
				// keep handling signals meanwhile.
				last = time.Now()
				go chat.Cancel()
				fmt.Fprintln(os.Stderr, "(cancelling; press Ctrl-C again within 2s to quit)")
			}
		}
	}()

	runErr := chat.Run(runCtx, conn)
	quit() // from here on, a signal hurries the shutdown
	shutdownStarted.Store(true)

	shutdownAgent(hurryCtx, conn, cmd, killAgent)
	acpclient.KillGroup(cmd) // children that outlived the agent itself

	closeTime := shutdownTimeout
	if hurryCtx.Err() != nil {
		closeTime = closeTimeout
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), closeTime)
	defer closeCancel()
	if err := chat.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "acp-chat: closing mirror: %v\n", err)
	}

	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		fmt.Fprintf(os.Stderr, "acp-chat: %s\n", acpchat.TermSafe(runErr.Error()))
		if !interrupted.Load() {
			return 1
		}
	}
	if interrupted.Load() {
		return exitInterrupted
	}
	return 0
}

func startHint(name string, err error) string {
	if !errors.Is(err, exec.ErrNotFound) {
		return ""
	}
	if base := filepath.Base(name); base == "npx" || base == "node" {
		return " (is Node/npx installed?)"
	}
	return " (not found on PATH)"
}

// shutdownAgent closes the agent's stdin and waits up to shutdownTimeout
// (or until hurry ends) for it to exit; otherwise it kills the agent's
// process group. It reports the
// agent's non-zero exit status (unless we killed it) and whether we killed it.
func shutdownAgent(hurry context.Context, conn *acpclient.Conn, cmd *exec.Cmd, killAgent context.CancelFunc) (killed bool) {
	_ = conn.Close()
	exited := make(chan error, 1)
	go func() {
		<-conn.Done()
		exited <- cmd.Wait()
	}()
	var werr error
	wait := time.NewTimer(shutdownTimeout)
	defer wait.Stop()
	select {
	case werr = <-exited:
	case <-wait.C:
		killed = true
	case <-hurry.Done():
		killed = true
	}
	if killed {
		killAgent()
		// Also when the agent itself already exited but a child it left
		// holds its pipes: the group outlives the agent's own process.
		acpclient.KillGroup(cmd)
		werr = <-exited
	}
	var ee *exec.ExitError
	if !killed && errors.As(werr, &ee) {
		fmt.Fprintf(os.Stderr, "acp-chat: agent exited: %v\n", ee)
	}
	return killed
}
