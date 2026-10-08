package stream

// Local control: each running stream listens on one Unix socket in a
// current-user-only directory. The socket path is the registry entry: a
// second stream of the same session is refused, a socket nobody listens on
// is stale and replaced, and `stream stop` and Claude's hook command reach
// the stream through it. Nothing is queued here; it is only a handoff.

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// RunDir is the directory for stream sockets and Claude session discovery.
// It is short (Unix socket paths are limited to ~104 bytes) and private.
func RunDir() (string, error) {
	dir := fmt.Sprintf("/tmp/entire-stream-%d", os.Getuid())
	if d := os.Getenv("ENTIRE_STREAM_RUN_DIR"); d != "" {
		dir = d
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return "", err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || !ok || int(st.Uid) != os.Getuid() || fi.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("%s must be a directory owned by you with mode 0700", dir)
	}
	return dir, nil
}

func socketPath(ref Ref) (string, error) {
	dir, err := RunDir()
	if err != nil {
		return "", err
	}
	name := ref.Provider + "-" + ref.ID
	if len(name) > 60 || filepath.Base(name) != name {
		h := sha256.Sum256([]byte(ref.String()))
		name = ref.Provider + "-" + hex.EncodeToString(h[:12])
	}
	return filepath.Join(dir, name+".sock"), nil
}

type controlRequest struct {
	Op      string          `json:"op"` // stop, hook, ping
	Payload json.RawMessage `json:"payload,omitempty"`
}

type controlReply struct {
	OK    bool   `json:"ok"`
	PID   int    `json:"pid"`
	Error string `json:"error,omitempty"`
}

// control is a stream's listening socket.
type control struct {
	ln    net.Listener
	path  string
	stop  chan struct{} // closed on a stop request
	hooks chan json.RawMessage
	over  chan struct{} // closed when hooks overflowed
}

// listenControl claims the session's socket, refusing a live duplicate.
func listenControl(ref Ref) (*control, error) {
	path, err := socketPath(ref)
	if err != nil {
		return nil, err
	}
	if r, err := ask(path, controlRequest{Op: "ping"}, time.Second); err == nil {
		return nil, fmt.Errorf("%s is already being streamed by process %d (stop it with `entire session stream stop %s`)", ref, r.PID, ref)
	}
	_ = os.Remove(path) // stale: nobody answers
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("control socket %s: %w", path, err)
	}
	_ = os.Chmod(path, 0o600)
	c := &control{ln: ln, path: path, stop: make(chan struct{}), hooks: make(chan json.RawMessage, 1024), over: make(chan struct{})}
	go c.serve()
	return c, nil
}

func (c *control) serve() {
	for {
		conn, err := c.ln.Accept()
		if err != nil {
			return
		}
		go c.handle(conn)
	}
}

func (c *control) handle(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	sc := bufio.NewScanner(conn)
	sc.Buffer(nil, maxRecordBytes+1024)
	if !sc.Scan() {
		return
	}
	var req controlRequest
	reply := controlReply{OK: true, PID: os.Getpid()}
	if json.Unmarshal(sc.Bytes(), &req) != nil {
		reply = controlReply{Error: "bad request", PID: os.Getpid()}
	}
	switch req.Op {
	case "stop":
		select {
		case <-c.stop:
		default:
			close(c.stop)
		}
	case "hook":
		select {
		case c.hooks <- req.Payload:
		default:
			select {
			case <-c.over:
			default:
				close(c.over)
			}
		}
	}
	b, _ := json.Marshal(reply)
	_, _ = conn.Write(append(b, '\n'))
}

func (c *control) close() {
	_ = c.ln.Close()
	_ = os.Remove(c.path)
}

// ask sends one request to a stream's socket and reads its reply.
func ask(path string, req controlRequest, timeout time.Duration) (controlReply, error) {
	var r controlReply
	conn, err := net.DialTimeout("unix", path, timeout)
	if err != nil {
		return r, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	b, _ := json.Marshal(req)
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return r, err
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return r, err
	}
	if err := json.Unmarshal(line, &r); err != nil {
		return r, err
	}
	if r.Error != "" {
		return r, errors.New(r.Error)
	}
	return r, nil
}

// Stop asks the stream of ref, in any terminal, to stop. It does not touch
// the observed agent.
func Stop(ref Ref) error {
	path, err := socketPath(ref)
	if err != nil {
		return err
	}
	r, err := ask(path, controlRequest{Op: "stop"}, 2*time.Second)
	if err != nil {
		if _, statErr := os.Stat(path); statErr == nil {
			_ = os.Remove(path) // nobody answers: stale
		}
		return fmt.Errorf("no running stream for %s", ref)
	}
	fmt.Printf("asked process %d to stop streaming %s\n", r.PID, ref)
	return nil
}
