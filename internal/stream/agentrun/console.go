package agentrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
)

// errRefusedPrinted is a refusal whose catalogue message is printed: the
// command exits 1 and prints nothing more.
var errRefusedPrinted = &ExitCodeError{Code: 1, Agent: "entire stream"}

// PrintFailure writes f as the terminal shows it.
func PrintFailure(w io.Writer, f Failure) {
	what, fix := f.Message()
	if what == "" {
		return
	}
	s := "✗ " + what + "\n"
	if fix != "" {
		s += "  → " + fix + "\n"
	}
	_, _ = io.WriteString(w, s) //nolint:errcheck // the terminal's
}

// RunConsole is entire stream <agent> --console in this terminal: it
// streams the session (as the passive command does), runs the session
// host around c.Driver and attaches this terminal to it. It returns when
// the session ends; an agent that failed gives its *ExitCodeError.
func RunConsole(ctx context.Context, c ConsoleConfig) (err error) {
	if c.Handshake != nil {
		c.hs = &handshake{w: c.Handshake}
		defer func() {
			if err != nil {
				c.hs.send(handshakeError, err.Error()) // nothing once it said ready or refused
			}
		}()
	}
	if c.Machine == "" {
		c.Machine, _ = os.Hostname() //nolint:errcheck // "" reads as unknown
	}
	if c.Out == nil {
		c.Out = io.Discard
	}
	command := "entire stream " + c.Program + " --console"
	s, err := StartStreaming(ctx, c.Options, c.Project, c.SessionID, c.Status, command)
	if errors.Is(err, entireapi.ErrRepoNotOnboarded) {
		c.refuse(Failure{Kind: FailRepoNotOnboarded, Onboard: onboardCommand(ctx, c.Project)})
	}
	if err != nil {
		return err
	}
	defer func() { s.Client.Close() }()
	if err := c.Status.toSessionLog(c.Project.Repo, c.SessionID); err != nil {
		return err
	}
	// The console's calls (the host channel, its state, events, acks,
	// permissions) go on a client of their own: a 401 on the transcript
	// stream stops the transcript's client for good, and the console must
	// still reach entire-api to learn the login works again. Its 401s
	// never stop it; each call retries with a refreshed token.
	api := livestream.NewClient(livestream.Config{Credentials: newCredentials(c.Options, c.Project.Repo), Version: Version(), Report: c.Status.Line})
	defer api.Close()
	h := newHost(ctx, c, api)
	defer h.cancel()
	// lastSeq is kept (exactly once across restarts); a previous host that
	// never said it ended crashed: this one's first host/state says it
	// restarted (host.online's after).
	prev, err := readConsoleState(c.Project.Repo, c.SessionID)
	if err != nil {
		return err
	}
	if prev.Running && prev.PID != 0 && prev.PID != os.Getpid() && !processRunning(prev.PID) {
		c.Status.Printf("console: the session's previous host (pid %d on %s) ended unexpectedly", prev.PID, prev.Machine)
		h.after = afterRestart
	}
	if err := h.connect(); err != nil {
		return err
	}
	if err := updateConsoleState(c.Project.Repo, c.SessionID, func(st *consoleState) {
		st.PID, st.Machine, st.Running = os.Getpid(), c.Machine, true
	}); err != nil {
		return err
	}
	// SIGTERM or SIGHUP (the terminal closed) ends the session as /exit
	// does, so the agent, in a process group of its own, isn't left
	// behind. Ctrl-C (SIGINT, without a line editor) is the terminal's
	// interrupt: taken from here on, so one during the agent's start
	// interrupts rather than kills this process and orphans the agent.
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	h.g.Go(func() {
		for {
			select {
			case <-h.ctx.Done():
				return
			case sig := <-signals:
				h.post(evSignal{sig})
			}
		}
	})
	var g group // RunConsole's own goroutines: joined before it returns
	defer g.wait(joinWait)
	var hosting *hostSocket
	if c.hs != nil {
		if hosting, err = serveTerminals(c, h); err != nil {
			return err
		}
		defer hosting.stop()
	}
	if err := c.Driver.Start(ctx, c.SessionID, c.Resume, h.onReport); err != nil {
		// Nothing runs: not a crashed host for the next one.
		if werr := updateConsoleState(c.Project.Repo, c.SessionID, func(st *consoleState) { st.Running = false }); werr != nil {
			c.Status.Printf("console: %v", werr)
		}
		return fmt.Errorf("start %s: %w", c.Program, err)
	}
	if hist, ok := c.Driver.(Historian); ok && c.Resume {
		h.seedHistory(hist.History(c.SessionID))
	}
	if c.SkipsPermissions {
		h.warnSkip()
	}
	f := &following{c: c, h: h, s: s, id: c.SessionID, g: &g}
	f.start(ctx)
	h.onLogin = func() { f.restart(ctx, h.ctx) }

	var detachTerminal func()
	if hosting != nil {
		h.onTerminals = hosting.setTerminals
		c.hs.send(handshakeReady, hosting.entry.Socket)
	} else {
		h.endWhenAlone = true // the terminal is this command's: nothing to come back to
		local, remote := net.Pipe()
		h.attach(local)
		client := &termClient{agent: c.Agent, program: c.Program, conn: remote, in: c.In, out: c.Out, interrupts: interrupts}
		clientDone := make(chan error, 1)
		g.Go(func() { clientDone <- client.run(ctx) })
		detachTerminal = func() {
			_ = remote.Close()
			if err := <-clientDone; err != nil {
				c.Status.Printf("console: the terminal: %v", err)
			}
		}
	}

	runErr := h.run()
	if hosting != nil {
		hosting.stop() // at once: no terminal attaches to a session that ended, and a reattach starts anew
	}
	f.finish()
	h.closeTerminals()
	if detachTerminal != nil {
		detachTerminal()
	}
	h.join()
	// A stale "running" only reads as a crash later.
	if err := updateConsoleState(c.Project.Repo, c.SessionID, func(st *consoleState) { st.Running = false }); err != nil {
		c.Status.Printf("console: %v", err)
	}
	s = f.streaming()
	s.Client.Close()
	c.Status.Summary(s.Starter.Started(), c.Project.Repo)
	if runErr != nil {
		return runErr
	}
	if h.exitCode != 0 {
		return &ExitCodeError{Code: h.exitCode, Agent: c.Program}
	}
	return nil
}

// errTranscript401 is the transcript client's 401: the login expired,
// though the host channel may still be up.
var errTranscript401 = fmt.Errorf("the transcript stream: %w", livestream.ErrUnauthorized)

// following is the session's transcript stream: Follow on the current
// client, started again on a new client after the login came back. Its
// restart runs off the host's loop (it starts a live stream: network
// calls); mu keeps it and finish apart.
type following struct {
	mu     sync.Mutex
	c      ConsoleConfig
	h      *host
	s      *Streaming
	id     string // the session followed
	stop   context.CancelFunc
	end    chan struct{}
	result chan error
	cause  func() error // why the client stopped; nil reads the client's (tests set it)
	g      *group       // its goroutines
}

func (f *following) start(ctx context.Context) {
	fctx, stop := context.WithCancel(ctx)
	f.stop, f.end, f.result = stop, make(chan struct{}), make(chan error, 1)
	end, result, s, id := f.end, f.result, f.s, f.id
	f.g.Go(func() { result <- f.c.Follow(fctx, id, s.Starter, end) })
	// The transcript client's own 401 says the same as the channel's.
	f.g.Go(func() {
		select {
		case <-s.Client.Stopped():
			if errors.Is(s.Client.Cause(), livestream.ErrUnauthorized) {
				f.h.post(evChannel{errTranscript401})
			}
		case <-fctx.Done():
		}
	})
}

// restart starts the transcript streams again on a new client when the
// old one stopped at a 401: each resumes from its state file, so nothing
// is lost or sent twice. The new client's start is bounded by callCtx
// (the host's), the follow's run by ctx.
func (f *following) restart(ctx, callCtx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cause := f.s.Client.Cause
	if f.cause != nil {
		cause = f.cause
	}
	if !errors.Is(cause(), livestream.ErrUnauthorized) {
		return
	}
	f.stop() // its streams stay open
	if err := <-f.result; err != nil {
		f.c.Status.Printf("follow %s session %s: %v", f.c.Agent, f.id, err)
	}
	f.s.Client.Close()
	// Its result is taken: until a new follow starts, the current one
	// reads as ended, so finish (and the next login's restart) don't wait
	// for a follow that no longer runs.
	f.result = make(chan error, 1)
	f.result <- nil
	s, err := StartStreaming(callCtx, f.c.Options, f.c.Project, f.id, f.c.Status, "entire stream "+f.c.Program+" --console")
	if err != nil {
		f.c.Status.Printf("console: restart the live stream: %v", err)
		return
	}
	f.s = s
	f.start(ctx)
}

// finish ends the transcript: it settles, then session.close.
func (f *following) finish() {
	f.mu.Lock()
	defer f.mu.Unlock()
	close(f.end)
	if err := <-f.result; err != nil {
		f.c.Status.Printf("follow %s session %s: %v", f.c.Agent, f.id, err)
	}
	f.stop()
}

// hostSocket is the host's socket and its registry entry.
type hostSocket struct {
	ln       net.Listener
	entry    HostEntry
	repo     string
	stopOnce sync.Once
	release  func() // the socket's lock
}

// serveTerminals makes this process the session's host: it listens on
// the session's socket in the per-user folder (terminals of this user
// only), registers itself and records the socket in the console state.
func serveTerminals(c ConsoleConfig, h *host) (*hostSocket, error) {
	dir, err := RunDir()
	if err != nil {
		return nil, err
	}
	socket := SocketPath(dir, c.SessionID)
	release, err := claimSocket(socket)
	if err != nil {
		return nil, err
	}
	ln, err := (&net.ListenConfig{}).Listen(h.ctx, "unix", socket)
	if err != nil {
		release()
		return nil, fmt.Errorf("listen on %s: %w", socket, err)
	}
	if err := restrictSocket(socket); err != nil {
		_ = ln.Close()
		release()
		return nil, fmt.Errorf("listen on %s: %w", socket, err)
	}
	h.g.Go(func() { acceptTerminals(ln, c.Status, h.attach) })
	entry := HostEntry{Session: c.SessionID, Agent: c.Agent, Program: c.Program, Checkout: c.Project.Repo,
		Socket: socket, PID: os.Getpid(), Machine: c.Machine, Started: time.Now()}
	if err := RegisterHost(entry); err != nil {
		_ = ln.Close()
		release()
		return nil, err
	}
	if err := updateConsoleState(c.Project.Repo, c.SessionID, func(st *consoleState) { st.Socket = socket }); err != nil {
		c.Status.Printf("console: %v", err)
	}
	return &hostSocket{ln: ln, entry: entry, repo: c.Project.Repo, release: release}, nil
}

// acceptTerminals hands each terminal of this user that connects to ln to
// attach, until ln is closed. A failed accept (too many open files, a
// connection aborted as it came) is retried after a pause, growing to a
// second: one such error doesn't leave a registered host that takes no
// terminal.
func acceptTerminals(ln net.Listener, status *Status, attach func(net.Conn)) {
	var pause time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			pause = min(max(2*pause, 5*time.Millisecond), time.Second)
			status.Printf("console: accept a terminal: %v; retrying in %s", err, pause)
			time.Sleep(pause)
			continue
		}
		pause = 0
		if err := peerIsThisUser(conn); err != nil {
			status.Printf("console: refused a terminal: %v", err)
			_ = conn.Close()
			continue
		}
		attach(conn)
	}
}

// setTerminals records the terminal count in the registry entry.
func (s *hostSocket) setTerminals(n int) {
	s.entry.Terminals = n
	_ = RegisterHost(s.entry) //nolint:errcheck // the count is a hint for list --live
}

func (s *hostSocket) stop() {
	s.stopOnce.Do(func() {
		UnregisterHost(s.entry.Session)
		_ = s.ln.Close()
		_ = os.Remove(s.entry.Socket)
		s.release()
	})
}

// streaming is the current live stream.
func (f *following) streaming() *Streaming {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.s
}

var githubRemote = regexp.MustCompile(`github\.com[:/]([^/]+)/([^/]+?)(\.git)?/?$`)

// onboardCommand is the command that onboards the checkout's origin.
func onboardCommand(ctx context.Context, project *Checkout) string {
	out, err := gitCmd(ctx, project.Repo, "remote", "get-url", "origin")
	if m := githubRemote.FindStringSubmatch(strings.TrimSpace(string(out))); err == nil && m != nil {
		return "entire repo mirror add /gh/" + m[1] + "/" + m[2]
	}
	return "entire repo mirror add /gh/OWNER/REPO"
}
