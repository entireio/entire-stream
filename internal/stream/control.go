package stream

// Local control: each running stream listens on one Unix socket in a
// current-user-only directory. The socket path is the registry entry: a
// second stream of the same session is refused, a socket nobody listens on
// is stale and replaced, and `stream stop` and Claude's hook command reach
// the stream through it. Nothing is queued here; it is only a handoff.

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	// The directory is the user's own (default, or their ENTIRE_STREAM_RUN_DIR),
	// checked below to be private.
	if err := os.MkdirAll(dir, 0o700); err != nil { //nolint:gosec // G703: see above
		return "", fmt.Errorf("run directory: %w", err)
	}
	fi, err := os.Lstat(dir) //nolint:gosec // G703: see above
	if err != nil {
		return "", fmt.Errorf("run directory: %w", err)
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
	lock  *os.File // holds the session's ownership lock while the stream runs
	path  string
	stop  chan struct{} // closed on a stop request
	hooks chan json.RawMessage
	over  chan struct{} // closed when hooks overflowed
}

// lockOwner takes the session's ownership lock without waiting. The lock
// (flock on <socket>.lock) is the atomic claim: exactly one process holds it,
// and the kernel releases it when that process exits, so a crashed owner's
// leftovers are reclaimable while a live one's are never touched.
func lockOwner(path string) (*os.File, bool, error) {
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // G304: in the private run directory
	if err != nil {
		return nil, false, fmt.Errorf("lock %s: %w", path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("lock %s: %w", path, err)
	}
	return f, true, nil
}

// listenControl claims the session, refusing a live duplicate.
func listenControl(ref Ref) (*control, error) {
	path, err := socketPath(ref)
	if err != nil {
		return nil, err
	}
	lock, owned, err := lockOwner(path)
	if err != nil {
		return nil, err
	}
	if !owned {
		pid := "another process"
		if r, err := ask(path, controlRequest{Op: "ping"}, time.Second); err == nil {
			pid = fmt.Sprintf("process %d", r.PID)
		}
		return nil, fmt.Errorf("%s is already being streamed by %s (stop it with `entire session stream stop %s`)", ref, pid, ref)
	}
	// Holding the lock: any socket here was left by an owner that is gone.
	_ = os.Remove(path)
	ln, err := net.Listen("unix", path) //nolint:noctx // a local Unix listener for the stream's lifetime
	if err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("control socket %s: %w", path, err)
	}
	if ul, ok := ln.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false) // close removes the path itself, while still the owner
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(path)
		_ = lock.Close()
		return nil, fmt.Errorf("control socket %s: %w", path, err)
	}
	c := &control{ln: ln, lock: lock, path: path, stop: make(chan struct{}), hooks: make(chan json.RawMessage, 1024), over: make(chan struct{})}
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
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return
	}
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
	// The asker may already have given up; there is nothing to do then.
	_, _ = conn.Write(append(encodeJSON(reply), '\n')) //nolint:errcheck // see above
}

// close removes the socket while still holding the ownership lock, so it
// can only ever remove this stream's own entry, then releases the lock.
func (c *control) close() {
	_ = c.ln.Close()
	_ = os.Remove(c.path)
	_ = c.lock.Close()
}

// ask sends one request to a stream's socket and reads its reply.
func ask(path string, req controlRequest, timeout time.Duration) (controlReply, error) {
	var r controlReply
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return r, fmt.Errorf("control socket: %w", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return r, fmt.Errorf("control socket: %w", err)
	}
	if _, err := conn.Write(append(encodeJSON(req), '\n')); err != nil {
		return r, fmt.Errorf("control socket: %w", err)
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return r, fmt.Errorf("control socket: %w", err)
	}
	if err := json.Unmarshal(line, &r); err != nil {
		return r, fmt.Errorf("control socket reply: %w", err)
	}
	if r.Error != "" {
		return r, errors.New(r.Error)
	}
	return r, nil
}

// Stop asks the stream of ref, in any terminal, to stop, and reports it on
// w. It does not touch the observed agent.
func Stop(w io.Writer, ref Ref) error {
	path, err := socketPath(ref)
	if err != nil {
		return err
	}
	r, err := ask(path, controlRequest{Op: "stop"}, 2*time.Second)
	if err != nil {
		// Only a confirmed stale entry (its owner's lock is free) is cleaned
		// up; a slow or starting owner's socket is left alone.
		if lock, owned, lerr := lockOwner(path); lerr == nil && owned {
			_ = os.Remove(path)
			_ = lock.Close()
			return fmt.Errorf("no running stream for %s", ref)
		}
		return fmt.Errorf("the stream for %s did not answer: %w", ref, err)
	}
	fmt.Fprintf(w, "asked process %d to stop streaming %s\n", r.PID, ref)
	return nil
}
