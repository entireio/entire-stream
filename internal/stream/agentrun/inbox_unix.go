//go:build darwin || linux

package agentrun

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
)

// inboxRoot is the folder of the inbox sockets: stream/inbox in Entire's
// per-user cache folder, found as the Entire CLI finds it (its userdirs):
// $XDG_CACHE_HOME/entire if set (absolute only), else ~/.cache/entire, on
// macOS too. Not the checkout's state folder, often too long for a socket
// path (104 bytes on macOS). Tests replace it.
var inboxRoot = func() (string, error) {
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

// openInbox is the lines sent to a Unix socket in inboxRoot, until ctx
// ends: <pid>.sock, renamed <session ID>.sock when a session starts
// streaming. Connections from another user are refused. errInboxOff when
// InboxEnv is not set.
func openInbox(ctx context.Context, status *Status) (<-chan string, error) {
	if os.Getenv(InboxEnv) != "1" {
		return nil, errInboxOff
	}
	dir, err := inboxRoot()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create %s: %w", dir, err)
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
	l.SetUnlinkOnClose(false) // it is renamed; removed below
	status.Printf("inbox: listening on %s", path)

	var mu sync.Mutex // path
	status.onSession(func(id string) {
		mu.Lock()
		defer mu.Unlock()
		to := filepath.Join(dir, filepath.Base(id)+".sock")
		if ctx.Err() != nil || to == path {
			return
		}
		if len(to) > maxSocketPath {
			status.Printf("inbox: %s is too long for a socket; it stays %s", to, path)
			return
		}
		if err := os.Rename(path, to); err != nil {
			status.Printf("inbox: rename %s to %s: %v", path, to, err)
			return
		}
		path = to
		status.Printf("inbox: listening on %s", path)
	})
	go func() {
		<-ctx.Done()
		_ = l.Close()
		mu.Lock()
		_ = os.Remove(path)
		mu.Unlock()
	}()

	messages := make(chan string)
	go func() {
		for {
			c, err := l.AcceptUnix()
			if err != nil {
				return // closed
			}
			go readInbox(ctx, c, messages, status)
		}
	}()
	return messages, nil
}

// readInbox passes on each non-empty line c sends, if c is this user's.
func readInbox(ctx context.Context, c *net.UnixConn, messages chan<- string, status *Status) {
	defer c.Close()
	if uid, err := connUID(c); err != nil || uid != os.Getuid() {
		status.Printf("inbox: refused a connection from another user (uid %d, %v)", uid, err)
		return
	}
	sc := bufio.NewScanner(c)
	for sc.Scan() {
		if sc.Text() == "" {
			continue
		}
		select {
		case messages <- sc.Text():
		case <-ctx.Done():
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

// onSession calls fn with the session the run streams now, if one has
// started, and with each one that starts after.
func (s *Status) onSession(fn func(id string)) {
	s.mu.Lock()
	s.onSessionFn = fn
	id := s.session
	s.mu.Unlock()
	if id != "" {
		fn(id)
	}
}
