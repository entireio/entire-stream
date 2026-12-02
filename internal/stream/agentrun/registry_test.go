//nolint:goconst // test values
package agentrun

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestRegistryListsLiveHostsAndDropsStaleOnes(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", t.TempDir())
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	gone := exec.CommandContext(t.Context(), "git", "--version") // a PID that ended
	if err := gone.Run(); err != nil {
		t.Fatal(err)
	}
	live := HostEntry{Session: "s-live", Agent: "Claude", Program: "claude", Checkout: "/home/dev/widgets", PID: os.Getpid(), Machine: "devbox", Socket: SocketPath(dir, "s-live")}
	dead := HostEntry{Session: "s-dead", Agent: "Claude", Program: "claude", Checkout: "/home/dev/other", PID: gone.Process.Pid, Socket: SocketPath(dir, "s-dead")}
	noSocket := HostEntry{Session: "s-nosock", Agent: "Claude", Program: "claude", PID: os.Getpid(), Socket: SocketPath(dir, "s-nosock")}
	for _, e := range []HostEntry{live, dead} {
		if err := os.WriteFile(e.Socket, nil, 0o600); err != nil { // stands for the socket
			t.Fatal(err)
		}
	}
	for _, e := range []HostEntry{live, dead, noSocket} {
		if err := RegisterHost(e); err != nil {
			t.Fatal(err)
		}
	}
	got, err := Hosts()
	if err != nil || len(got) != 1 || got[0].Session != "s-live" {
		t.Fatalf("Hosts = %+v %v, want only the live one", got, err)
	}
	for _, s := range []string{"s-dead", "s-nosock"} {
		if _, err := os.Stat(filepath.Join(dir, "hosts", hostFile(s))); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s's stale entry is still there: %v", s, err)
		}
	}
	if e, ok := FindHost("s-live"); !ok || e.Checkout != "/home/dev/widgets" {
		t.Fatalf("FindHost = %+v %v", e, ok)
	}
	UnregisterHost("s-live")
	if _, ok := FindHost("s-live"); ok {
		t.Fatal("still registered")
	}
}

// A host finds its own entry in the registry (it registers before it
// connects): only another process's entry is another host running.
func TestOtherHostRunningIsNotThisHost(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", t.TempDir())
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	other := exec.CommandContext(t.Context(), "sleep", "60") // another live process
	if err := other.Start(); err != nil {
		t.Skip("no sleep to stand for another host:", err)
	}
	t.Cleanup(func() { _ = other.Process.Kill(); _ = other.Wait() }) //nolint:errcheck // killed at the end
	for session, pid := range map[string]int{"s-self": os.Getpid(), "s-other": other.Process.Pid} {
		e := HostEntry{Session: session, Agent: "Claude", Program: "claude", PID: pid, Socket: SocketPath(dir, session)}
		if err := os.WriteFile(e.Socket, nil, 0o600); err != nil { // stands for the socket
			t.Fatal(err)
		}
		if err := RegisterHost(e); err != nil {
			t.Fatal(err)
		}
	}
	if otherHostRunning("s-self") {
		t.Error("this process's own entry reads as another host")
	}
	if !otherHostRunning("s-other") {
		t.Error("another process's entry doesn't read as a host running")
	}
	if otherHostRunning("s-none") {
		t.Error("no entry reads as a host running")
	}
}

// A session's host is found only through this user's registry, and only
// with its socket in the per-user folder: a socket path from the checkout
// (a crafted console state) or an entry pointing elsewhere is never
// dialed.
func TestHostsTrustOnlyTheRunDirsSockets(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", t.TempDir())
	elsewhere := filepath.Join(t.TempDir(), "evil.sock")
	if err := os.WriteFile(elsewhere, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	repo := t.TempDir()
	if err := writeConsoleState(repo, consoleID, consoleState{Running: true, PID: os.Getppid(), Socket: elsewhere}); err != nil {
		t.Fatal(err)
	}
	if e, ok := FindHost(consoleID); ok {
		t.Fatalf("FindHost = %+v from the checkout's state", e)
	}
	if err := RegisterHost(HostEntry{Session: consoleID, Program: "claude", PID: os.Getpid(), Socket: elsewhere}); err != nil {
		t.Fatal(err)
	}
	if e, ok := FindHost(consoleID); ok {
		t.Fatalf("FindHost = %+v: a socket outside the per-user folder", e)
	}
}
