//go:build unix

package agentrun

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// linuxOS is runtime.GOOS on Linux.
const linuxOS = "linux"

// darwinOS is runtime.GOOS on macOS.
const darwinOS = "darwin"

func TestRunDirIsPrivate(t *testing.T) {
	base := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", base)
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("%s: %v %v", dir, info, err)
	}
	if want := filepath.Join(base, fmt.Sprintf("entire-stream-%d", os.Getuid())); dir != want {
		t.Fatalf("dir %s, want %s", dir, want)
	}
	if runtime.GOOS == linuxOS {
		xdg := t.TempDir()
		t.Setenv("XDG_RUNTIME_DIR", xdg)
		if dir, err := RunDir(); err != nil || dir != filepath.Join(xdg, "entire-stream") {
			t.Fatalf("with XDG_RUNTIME_DIR: %s %v", dir, err)
		}
	}
}

// Someone else may have made the folder first in a shared /tmp: a folder
// open to others, or a link, is refused.
func TestRunDirRefusesAnOpenOrLinkedFolder(t *testing.T) {
	base := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", base)
	dir := filepath.Join(base, fmt.Sprintf("entire-stream-%d", os.Getuid()))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil { // not umask's
		t.Fatal(err)
	}
	if _, err := RunDir(); err == nil || !strings.Contains(err.Error(), "refusing") {
		t.Fatalf("a 0755 folder: %v", err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), dir); err != nil {
		t.Fatal(err)
	}
	if _, err := RunDir(); err == nil || !strings.Contains(err.Error(), "refusing") {
		t.Fatalf("a link: %v", err)
	}
}

func TestSocketPathFits(t *testing.T) {
	t.Parallel()
	p := SocketPath("/var/folders/xy/abcdefghijklmnopqrstuvwxyz0123/T/entire-stream-501", "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f")
	if len(p) >= 104 || !strings.HasSuffix(p, ".sock") {
		t.Fatalf("%s (%d bytes)", p, len(p))
	}
}

func TestPeerUIDIsTheCallers(t *testing.T) {
	t.Parallel()
	sock := filepath.Join(shortTempDir(t), "s.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	dialed := make(chan net.Conn, 1)
	go func() {
		c, err := (&net.Dialer{}).DialContext(t.Context(), "unix", sock)
		if err != nil {
			t.Error(err)
		}
		dialed <- c
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if c := <-dialed; c != nil {
		defer c.Close()
	}
	uid, err := peerUID(conn)
	if err != nil || uid != os.Getuid() {
		t.Fatalf("peer uid %d %v, want %d", uid, err, os.Getuid())
	}
}

// shortTempDir is a temporary folder with a path short enough for a
// socket's (t.TempDir's carry the test's name).
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "es") //nolint:usetesting // t.TempDir's paths are too long for a socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// One host per session: a host holds its socket's lock for its life, so a
// second is refused before it touches the socket; a socket left by a host
// that crashed (its lock gone with it) is removed.
func TestClaimSocket(t *testing.T) {
	t.Parallel()
	socket := filepath.Join(shortTempDir(t), "s.sock")
	if err := os.WriteFile(socket, nil, 0o600); err != nil { // a crashed host's
		t.Fatal(err)
	}
	release, err := claimSocket(socket)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(socket); !os.IsNotExist(err) {
		t.Fatalf("the stale socket is still there: %v", err)
	}
	if _, err := claimSocket(socket); err == nil || !strings.Contains(err.Error(), "already") {
		t.Fatalf("a second claim = %v, want refused", err)
	}
	release()
	// A process another test starts at the same moment may hold a copy of
	// the lock's descriptor between its fork and its exec (it closes on
	// exec): the claim succeeds once that copy is gone.
	var again func()
	streamtest.WaitFor(t, "the claim after the release", func() bool {
		again, err = claimSocket(socket)
		return err == nil
	})
	again()
}

// A registered host whose socket no longer answers (its PID reused by
// another process) is gone: attaching says so, and its entry is dropped.
func TestAttachToAGoneHost(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", shortTempDir(t))
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	e := HostEntry{Session: consoleID, Program: claudeProgram, PID: os.Getpid(), Socket: SocketPath(dir, consoleID)}
	if err := os.WriteFile(e.Socket, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RegisterHost(e); err != nil {
		t.Fatal(err)
	}
	err = AttachHost(t.Context(), e, strings.NewReader(""), io.Discard)
	if !errors.Is(err, ErrHostGone) {
		t.Fatalf("AttachHost = %v, want ErrHostGone", err)
	}
	if _, ok := FindHost(consoleID); ok {
		t.Fatal("the gone host is still registered")
	}
}
