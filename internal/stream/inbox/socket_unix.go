//go:build darwin || linux

package inbox

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"sync"
	"time"
)

// root is the folder of the sockets: stream/inbox in Entire's per-user
// cache folder, found as the Entire CLI finds it (its userdirs):
// $XDG_CACHE_HOME/entire if set (absolute only), else ~/.cache/entire, on
// macOS too. Not the checkout's state folder, often too long for a socket
// path (104 bytes on macOS). Tests replace it.
var root = func() (string, error) {
	if xdg := os.Getenv("XDG_CACHE_HOME"); xdg != "" {
		if !filepath.IsAbs(xdg) {
			return "", fmt.Errorf("XDG_CACHE_HOME=%q is not an absolute path", xdg)
		}
		return filepath.Join(xdg, "entire", "stream", "inbox"), nil
	}
	home, err := entireHome()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".cache", "entire", "stream", "inbox"), nil
}

// entireHome is the user's home as the Entire CLI takes it: $HOME, except
// for root or without $HOME, where it is the user database's, so a root run
// with a user's environment (sudo -E) never writes root's files into that
// user's home.
func entireHome() (string, error) {
	if os.Geteuid() == 0 || os.Getenv("HOME") == "" {
		if u, err := user.Current(); err == nil && u.HomeDir != "" {
			return u.HomeDir, nil
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("find the home folder: %w", err)
	}
	return home, nil
}

// maxSocketPath is the longest socket path every Unix takes (sun_path is
// 104 bytes on macOS, with its terminating NUL).
const maxSocketPath = 103

// Socket is an inbox fed by a Unix socket in root named after the session
// streamed, <session ID>.sock, listened on from SetSession. Each non-empty
// line a connection sends is a message; connections from another user are
// refused.
type Socket struct {
	dir      string
	report   func(string)
	messages chan string
	done     chan struct{}
	once     sync.Once

	mu   sync.Mutex
	l    *net.UnixListener // nil until SetSession
	path string
	file os.FileInfo // the socket's file, removed only while it is at path
}

// Open prepares the inbox folder; nothing listens until SetSession. report
// gets what is worth logging: where it listens and what it refuses.
func Open(report func(string)) (*Socket, error) {
	dir, err := root()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create %s: %w", dir, err)
	}
	// MkdirAll leaves a folder that exists as it is.
	if err := os.Chmod(dir, 0o700); err != nil { //nolint:gosec // a folder: 0700 is the user's alone
		return nil, fmt.Errorf("restrict %s: %w", dir, err)
	}
	return &Socket{dir: dir, report: report, messages: make(chan string), done: make(chan struct{})}, nil
}

// Messages is the lines sent to the socket.
func (s *Socket) Messages() <-chan string { return s.messages }

// Path is where the socket listens, "" before SetSession.
func (s *Socket) Path() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.path
}

// SetSession listens on <id>.sock, the session the run streams now, and
// stops listening for the one before (a run can move on to a new session).
// It replaces a socket a previous run of the session left, but not one
// another run still listens on; then, or on failure, nothing changes
// (reported).
func (s *Socket) SetSession(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.done:
		return
	default:
	}
	to := filepath.Join(s.dir, filepath.Base(id)+".sock")
	if to == s.path {
		return
	}
	if len(to) > maxSocketPath {
		s.report(fmt.Sprintf("inbox: %s is longer than a socket path can be (%d bytes); set XDG_CACHE_HOME to a shorter folder", to, maxSocketPath))
		return
	}
	if live(to) {
		s.report(fmt.Sprintf("inbox: another run listens on %s; not listening for session %s", to, id))
		return
	}
	_ = os.Remove(to) // a previous run's
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: to, Net: "unix"})
	if err != nil {
		s.report(fmt.Sprintf("inbox: listen on %s: %v", to, err))
		return
	}
	l.SetUnlinkOnClose(false) // removed by stop, while still this socket's
	info, err := os.Lstat(to)
	if err != nil {
		_ = l.Close()
		s.report(fmt.Sprintf("inbox: inspect %s: %v", to, err))
		return
	}
	s.stop()
	s.l, s.path, s.file = l, to, info
	go s.accept(l)
	s.report("inbox: listening on " + to)
}

// Close stops listening and removes the socket. Messages is not closed.
func (s *Socket) Close() error {
	s.once.Do(func() {
		close(s.done)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stop()
	})
	return nil
}

// stop closes the listener and removes its file while it is still this
// socket's (not one another run put there). s.mu is held.
func (s *Socket) stop() {
	if s.l == nil {
		return
	}
	_ = s.l.Close()
	if info, err := os.Lstat(s.path); err == nil && os.SameFile(info, s.file) {
		_ = os.Remove(s.path)
	}
	s.l, s.path, s.file = nil, "", nil
}

// live reports whether a socket at path answers.
func live(path string) bool {
	c, err := (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "unix", path)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

func (s *Socket) accept(l *net.UnixListener) {
	for {
		c, err := l.AcceptUnix()
		if err != nil {
			return // closed
		}
		go s.read(c)
	}
}

// read passes on each non-empty line c sends, if c is this user's.
func (s *Socket) read(c *net.UnixConn) {
	defer c.Close()
	if uid, err := connUID(c); err != nil || uid != os.Getuid() {
		s.report(fmt.Sprintf("inbox: refused a connection from another user (uid %d, %v)", uid, err))
		return
	}
	sc := bufio.NewScanner(c)
	for sc.Scan() {
		if sc.Text() == "" {
			continue
		}
		select {
		case s.messages <- sc.Text():
		case <-s.done:
			return
		}
	}
	_ = sc.Err() //nolint:errcheck // the sender went away
}

// connUID is the user of the process at the other end of c.
func connUID(c *net.UnixConn) (int, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return -1, fmt.Errorf("the connection: %w", err)
	}
	uid, uidErr := -1, error(nil)
	if err := raw.Control(func(fd uintptr) { uid, uidErr = peerUID(int(fd)) }); err != nil {
		return -1, fmt.Errorf("the connection: %w", err)
	}
	return uid, uidErr
}
