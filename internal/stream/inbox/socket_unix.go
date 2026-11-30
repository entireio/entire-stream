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
	"strconv"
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

// Socket is an inbox fed by a Unix socket in root: <pid>.sock, renamed
// <session ID>.sock by SetSession. Each non-empty line a connection sends
// is a message; connections from another user are refused.
type Socket struct {
	dir      string
	l        *net.UnixListener
	report   func(string)
	messages chan string
	done     chan struct{}
	once     sync.Once

	mu   sync.Mutex
	path string
	file os.FileInfo // the socket's file, which Close removes only while it is at path
}

// Open listens on root/<pid>.sock. report gets what is worth logging: where
// it listens and the connections it refuses.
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
	path := filepath.Join(dir, strconv.Itoa(os.Getpid())+".sock")
	if len(path) > maxSocketPath {
		return nil, fmt.Errorf("%s is longer than a socket path can be (%d bytes); set XDG_CACHE_HOME to a shorter folder", path, maxSocketPath)
	}
	_ = os.Remove(path) // a previous run's with this PID
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", path, err)
	}
	l.SetUnlinkOnClose(false) // it is renamed; Close removes it
	info, err := os.Lstat(path)
	if err != nil {
		_ = l.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("inspect %s: %w", path, err)
	}
	s := &Socket{dir: dir, l: l, report: report, messages: make(chan string), done: make(chan struct{}), path: path, file: info}
	report("inbox: listening on " + path)
	go s.accept()
	return s, nil
}

// Messages is the lines sent to the socket.
func (s *Socket) Messages() <-chan string { return s.messages }

// Path is where the socket is now.
func (s *Socket) Path() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.path
}

// SetSession renames the socket <id>.sock, replacing one a previous run of
// the session left, but not one another run still listens on; otherwise,
// or on failure, it stays where it is (reported).
func (s *Socket) SetSession(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	to := filepath.Join(s.dir, filepath.Base(id)+".sock")
	select {
	case <-s.done:
		return
	default:
	}
	if to == s.path {
		return
	}
	if len(to) > maxSocketPath {
		s.report(fmt.Sprintf("inbox: %s is too long for a socket; it stays %s", to, s.path))
		return
	}
	if live(to) {
		s.report(fmt.Sprintf("inbox: another run listens on %s; it stays %s", to, s.path))
		return
	}
	if err := os.Rename(s.path, to); err != nil {
		s.report(fmt.Sprintf("inbox: rename %s to %s: %v", s.path, to, err))
		return
	}
	s.path = to
	s.report("inbox: listening on " + to)
}

// Close stops listening and removes the socket. Messages is not closed.
func (s *Socket) Close() error {
	var err error
	s.once.Do(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		close(s.done)
		err = s.l.Close()
		// Only while it is still this socket's: not one another run put there.
		if info, statErr := os.Lstat(s.path); statErr == nil && os.SameFile(info, s.file) {
			_ = os.Remove(s.path)
		}
	})
	if err != nil {
		return fmt.Errorf("close the inbox: %w", err)
	}
	return nil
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

func (s *Socket) accept() {
	for {
		c, err := s.l.AcceptUnix()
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
