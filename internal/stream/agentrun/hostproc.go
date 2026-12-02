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
	"path/filepath"
	"strings"
	"time"
)

// The host process's environment: the session it runs, and whether it
// resumes it.
const (
	HostEnv       = "ENTIRE_STREAM_CONSOLE_HOST"
	hostResumeEnv = "ENTIRE_STREAM_CONSOLE_RESUME"
	hostStartWait = 30 * time.Second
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

// StartHost starts session id's host for checkout repo with args (the
// command line, e.g. claude --console -- --model haiku) and waits for its
// handshake: the socket to attach to, or a refusal for the caller to
// print. The host's stderr goes to the session's log.
func StartHost(ctx context.Context, repo, program, id string, resume bool, args []string) (socket string, refusal *Failure, err error) {
	if err := ensureStateDir(repo); err != nil {
		return "", nil, err
	}
	logs, err := openStateDir(repo, LogsDir)
	if err != nil {
		return "", nil, err
	}
	logPath := filepath.Join(repo, LogsDir, program+"-"+id+".log")
	logFile, err := logs.OpenFile(filepath.Base(logPath), os.O_WRONLY|os.O_APPEND|os.O_CREATE|noFollow, 0o600)
	_ = logs.Close()
	if err != nil {
		return "", nil, fmt.Errorf("the session host's log: %w", err)
	}
	defer logFile.Close()
	cmd := hostExec(args)
	cmd.Env = append(cmd.Environ(), HostEnv+"="+id)
	if resume {
		cmd.Env = append(cmd.Env, hostResumeEnv+"=1")
	}
	detach(cmd)
	cmd.Stdin, cmd.Stderr = nil, logFile
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, fmt.Errorf("the session host's handshake: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return "", nil, fmt.Errorf("start the session host: %w", err)
	}
	go func() { _ = cmd.Wait() }() //nolint:errcheck // it outlives us; reaped if it ends first
	line := make(chan string, 1)
	go func() {
		s, _ := bufio.NewReader(out).ReadString('\n') //nolint:errcheck // "" is a host that ended first
		line <- strings.TrimSpace(s)
	}()
	select {
	case s := <-line:
		switch {
		case strings.HasPrefix(s, handshakeReady):
			return strings.TrimPrefix(s, handshakeReady), nil, nil
		case strings.HasPrefix(s, handshakeFailed):
			var f Failure
			if err := json.Unmarshal([]byte(strings.TrimPrefix(s, handshakeFailed)), &f); err != nil {
				return "", nil, fmt.Errorf("the session host refused: %s", s)
			}
			return "", &f, nil
		case strings.HasPrefix(s, handshakeError):
			return "", nil, errors.New(strings.TrimPrefix(s, handshakeError))
		default:
			return "", nil, fmt.Errorf("the session host did not start: %s (the log: %s)", lastLine(logPath), logPath)
		}
	case <-time.After(hostStartWait):
		_ = cmd.Process.Kill() //nolint:errcheck // a host that never answered
		return "", nil, fmt.Errorf("the session host did not answer in %s (see %s)", hostStartWait, logPath)
	case <-ctx.Done():
		return "", nil, fmt.Errorf("start the session host: %w", context.Cause(ctx))
	}
}

// lastLine is the last non-empty line of the log at path: why a host
// ended before its handshake.
func lastLine(path string) string {
	data, err := os.ReadFile(path) //nolint:gosec // the session's log, in the checkout's state folder
	if err != nil {
		return "no log"
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if line := lines[len(lines)-1]; len(line) <= 500 {
		return line
	}
	return lines[len(lines)-1][:500]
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
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		if nobodyListens(err) || (alive != nil && !alive()) {
			return fmt.Errorf("attach to the session host: %w (%w)", ErrHostGone, err)
		}
		return fmt.Errorf("attach to the session host: %w", err)
	}
	defer conn.Close()
	uid, err := peerUID(conn)
	if err != nil {
		return fmt.Errorf("attach to the session host: check %s's owner: %w", socket, err)
	}
	if uid != os.Getuid() {
		return fmt.Errorf("attach to the session host: %s is another user's (uid %d); not attaching", socket, uid)
	}
	c := &termClient{agent: agent, program: program, conn: conn, in: in, out: out}
	return c.run(ctx)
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
