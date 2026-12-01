//go:build unix

package agentrun

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// linuxOS is runtime.GOOS on Linux.
const linuxOS = "linux"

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
