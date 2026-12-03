package agentrun

// The console's session host as a process of its own: the command starts
// it (this binary again, with the same arguments), waits for its
// handshake on the host's stdout and attaches the terminal to its socket.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

// The host process's environment: the session it runs, and whether it
// resumes it.
const (
	HostEnv       = "ENTIRE_STREAM_CONSOLE_HOST"
	hostResumeEnv = "ENTIRE_STREAM_CONSOLE_RESUME"
	hostStartWait = 30 * time.Second
	hostEndWait   = 5 * time.Second
)

// The handshake lines the host writes on its stdout, then closes it.
const (
	handshakeReady  = "ready "  // the socket
	handshakeFailed = "failed " // a refusal before the agent started (a Failure, as JSON)
	handshakeError  = "error "  // any other error before it started
)

// hostExec is the host's command line: this binary again with args (the
// command line it was run with). Tests replace it (SetHostExec).
var hostExec = func(args []string) *exec.Cmd {
	self, err := os.Executable()
	if err != nil {
		self = os.Args[0]
	}
	return exec.Command(self, args...) //nolint:gosec // ourselves; it outlives this command on purpose
}

// SetHostExec makes the command start its host with f (tests: the test
// binary as entire-stream). It is not safe to call while hosts start.
func SetHostExec(f func(args []string) *exec.Cmd) { hostExec = f }

// IsHost reports whether this process is a console host, its session and
// whether it resumes it. It takes both out of the environment once read:
// they are the host's, not the agent's it starts.
func IsHost() (id string, resume, ok bool) {
	id, ok = os.LookupEnv(HostEnv)
	resume = os.Getenv(hostResumeEnv) == "1"
	_ = os.Unsetenv(HostEnv) // unsetting a name can't fail
	_ = os.Unsetenv(hostResumeEnv)
	return id, resume, ok
}

// A StartedHost is a session host StartHost started, which this terminal
// has yet to attach to (Attach). Until it has, an interrupt (Ctrl-C), a
// closed terminal or the end of StartHost's ctx ends the host: nobody saw
// its session, and the host, in a session of its own, would run on hidden.
type StartedHost struct {
	Socket string
	cmd    *exec.Cmd
	exited <-chan struct{}
	parent context.Context // StartHost's
	ctx    context.Context // parent, ended by an interrupt too
	stop   context.CancelFunc
}

// StartHost starts session id's host for checkout repo with args (the
// command line, e.g. claude --console -- --model haiku) and waits for its
// handshake: the host to attach to, or a refusal for the caller to print.
// The host's stderr goes to the session's log.
func StartHost(ctx context.Context, repo, program, id string, resume bool, args []string) (*StartedHost, *Failure, error) {
	if err := ensureStateDir(repo); err != nil {
		return nil, nil, err
	}
	logs, err := openStateDir(repo, LogsDir)
	if err != nil {
		return nil, nil, err
	}
	logPath := filepath.Join(repo, LogsDir, program+"-"+id+".log")
	logFile, err := logs.OpenFile(filepath.Base(logPath), os.O_WRONLY|os.O_APPEND|os.O_CREATE|noFollow, 0o600)
	_ = logs.Close()
	if err != nil {
		return nil, nil, fmt.Errorf("the session host's log: %w", err)
	}
	defer logFile.Close()
	// From the host's start until the terminal attached, an interrupt is
	// this command's to handle: it ends the host too (StartedHost).
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	started := false
	defer func() {
		if !started {
			stop()
		}
	}()
	cmd := hostExec(args)
	cmd.Env = append(cmd.Environ(), HostEnv+"="+id)
	if resume {
		cmd.Env = append(cmd.Env, hostResumeEnv+"=1")
	}
	detach(cmd)
	// A plain pipe, not StdoutPipe: Wait, which runs as soon as the host
	// started (to reap it whenever it ends), would close StdoutPipe's read
	// end, maybe before the handshake was read (os/exec: Wait must not be
	// called before the reads finish). This read end is ours: closed
	// once the handshake is read, or abandoned (the host ended, killed).
	out, outW, err := os.Pipe()
	if err != nil {
		return nil, nil, fmt.Errorf("the session host's handshake: %w", err)
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, outW, logFile
	err = cmd.Start()
	_ = outW.Close() // the host holds its own copy
	if err != nil {
		_ = out.Close()
		return nil, nil, fmt.Errorf("start the session host: %w", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }() //nolint:errcheck // it outlives us; reaped if it ends first
	line := make(chan string, 1)
	go func() {
		defer out.Close()
		s, _ := bufio.NewReader(out).ReadString('\n') //nolint:errcheck // "" is a host that ended first
		line <- strings.TrimSpace(s)
	}()
	h := &StartedHost{cmd: cmd, exited: exited, parent: ctx, ctx: sigCtx, stop: stop}
	select {
	case s := <-line:
		switch {
		case strings.HasPrefix(s, handshakeReady):
			started = true
			h.Socket = strings.TrimPrefix(s, handshakeReady)
			return h, nil, nil
		case strings.HasPrefix(s, handshakeFailed):
			var f Failure
			if err := json.Unmarshal([]byte(strings.TrimPrefix(s, handshakeFailed)), &f); err != nil {
				return nil, nil, fmt.Errorf("the session host refused: %s", s)
			}
			return nil, &f, nil
		case strings.HasPrefix(s, handshakeError):
			return nil, nil, errors.New(strings.TrimPrefix(s, handshakeError))
		default:
			return nil, nil, fmt.Errorf("the session host did not start: %s (the log: %s)", lastLine(logPath), logPath)
		}
	case <-time.After(hostStartWait):
		h.end()
		return nil, nil, fmt.Errorf("the session host did not answer in %s (see %s)", hostStartWait, logPath)
	case <-sigCtx.Done():
		h.end()
		return nil, nil, fmt.Errorf("start the session host: %w", context.Cause(sigCtx))
	}
}

// Attach runs this terminal's client on h until the session ends (as
// Attach does). An interrupt before the terminal is attached, or a
// failure to attach, ends the host.
func (h *StartedHost) Attach(agent, program string, in io.Reader, out io.Writer) error {
	conn, err := dialHost(h.ctx, h.Socket, nil)
	if err == nil && h.ctx.Err() != nil { // interrupted as it attached
		_ = conn.Close()
		err = fmt.Errorf("attach to the session host: %w", context.Cause(h.ctx))
	}
	if err != nil {
		h.end()
		h.stop()
		return err
	}
	// Attached: Ctrl-C is the terminal client's interrupt (taken before
	// StartHost's handling stops, so none falls in between), and a closed
	// terminal detaches.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	h.stop()
	defer conn.Close()
	c := &termClient{agent: agent, program: program, conn: conn, in: in, out: out, interrupts: interrupts}
	return c.run(h.parent)
}

// end ends the host, as a closed terminal does (SIGTERM: it ends the
// agent), and kills it if it hasn't ended in hostEndWait. It returns once
// the host's process is gone.
func (h *StartedHost) end() {
	if err := terminateHost(h.cmd.Process); err == nil {
		select {
		case <-h.exited:
			return
		case <-time.After(hostEndWait):
		}
	}
	_ = h.cmd.Process.Kill() //nolint:errcheck // one that ended already is as good
	<-h.exited
}

// logTail is how much of a log's end lastLine reads; noLog is its answer
// without one.
const (
	logTail = 8 << 10
	noLog   = "no log"
)

// lastLine is the last non-empty line of the log at path, cut to 500
// bytes: why a host ended before its handshake. It reads only the log's
// last logTail bytes (the log may be long: the session's every run). As
// the status log is written, it is read only as a regular file in a real
// directory: a symbolic link at the log or its folder is no log.
func lastLine(path string) string {
	dir := filepath.Dir(path)
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return noLog
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return noLog
	}
	f, err := localfs.OpenRead(root, filepath.Base(path))
	_ = root.Close()
	if err != nil {
		return noLog
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return noLog
	}
	from := max(st.Size()-logTail, 0)
	data, err := io.ReadAll(io.NewSectionReader(f, from, st.Size()-from))
	if err != nil {
		return noLog
	}
	text := strings.TrimSpace(string(data))
	line := text[strings.LastIndexByte(text, '\n')+1:]
	if len(line) > 500 {
		line = line[:500]
	}
	return line
}

// ErrHostGone is a registered host that isn't there: nothing listens on
// its socket, or its process ended; its entry is dropped. Any other
// failure to reach a host (no permission, a full backlog) is an error of
// its own, and the host stays registered.
var ErrHostGone = errors.New("the session's host is gone")

// AttachHost runs this terminal's client on registered host e (Attach); a
// host that isn't there, or whose process ended, is ErrHostGone, and e is
// unregistered.
func AttachHost(ctx context.Context, e HostEntry, in io.Reader, out io.Writer) error {
	err := attach(ctx, e.Socket, e.Agent, e.Program, func() bool { return processRunning(e.PID) }, in, out)
	if errors.Is(err, ErrHostGone) {
		UnregisterHost(e.Session)
	}
	return err
}

// Attach runs this terminal's client on the host at socket until the
// session ends: nil, or the agent's *ExitCodeError when it failed.
func Attach(ctx context.Context, socket, agent, program string, in io.Reader, out io.Writer) error {
	return attach(ctx, socket, agent, program, nil, in, out)
}

// attach is Attach; a socket that can't be dialed is ErrHostGone when
// nobody listens there (nobodyListens) or, with alive, the host's process
// ended.
func attach(ctx context.Context, socket, agent, program string, alive func() bool, in io.Reader, out io.Writer) error {
	// Ctrl-C (SIGINT, without a line editor) is the terminal's interrupt
	// from here on: never the default, which would kill this command.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	conn, err := dialHost(ctx, socket, alive)
	if err != nil {
		return err
	}
	defer conn.Close()
	c := &termClient{agent: agent, program: program, conn: conn, in: in, out: out, interrupts: interrupts}
	return c.run(ctx)
}

// dialHost connects to the host at socket, a host of this user only (see
// attach for alive).
func dialHost(ctx context.Context, socket string, alive func() bool) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		if nobodyListens(err) || (alive != nil && !alive()) {
			return nil, fmt.Errorf("attach to the session host: %w (%w)", ErrHostGone, err)
		}
		return nil, fmt.Errorf("attach to the session host: %w", err)
	}
	if err := peerIsThisUser(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("attach to the session host: can't confirm %s's host is this user's: %w; not attaching", socket, err)
	}
	return conn, nil
}

// handshake is the host's side: its stdout until it says ready.
type handshake struct{ w io.WriteCloser }

func (hs *handshake) send(kind, text string) {
	if hs == nil || hs.w == nil {
		return
	}
	_, _ = io.WriteString(hs.w, kind+text+"\n") //nolint:errcheck // a command that went away sees no host
	_ = hs.w.Close()
	hs.w = nil
}
