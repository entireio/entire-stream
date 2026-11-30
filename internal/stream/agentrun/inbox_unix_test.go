//go:build darwin || linux

package agentrun

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/creack/pty"
)

// With the inbox on, the agent runs on a pseudo-terminal in front of the
// user's: the user's keys still reach it, and a line written to the inbox
// socket, named after the streamed session, is typed into it and submitted.
func TestLaunchTypesInboxMessagesIntoTheAgent(t *testing.T) {
	t.Setenv(InboxEnv, "1")
	repo, work := t.TempDir(), t.TempDir()
	// A short folder: t.TempDir is often too long for a socket path.
	sockets, err := os.MkdirTemp("/tmp", "inbox") //nolint:usetesting // t.TempDir is too long for a socket path on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockets) })
	defer func(old func() (string, error)) { inboxRoot = old }(inboxRoot)
	inboxRoot = func() (string, error) { return filepath.Join(sockets, "inbox"), nil }
	// The user's terminal.
	user, userTTY, err := pty.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer user.Close()
	defer userTTY.Close()
	go func() { _, _ = io.Copy(io.Discard, user) }() //nolint:errcheck // the agent's screen

	status := NewStatus(io.Discard, "Claude", "claude", "")
	status.baseline(repo)
	script := `IFS= read -r a; printf '%s' "$a" > typed; IFS= read -r b; printf '%s' "$b" > inbox`
	done := make(chan error, 1)
	go func() {
		done <- Launch(t.Context(), LaunchConfig{
			Bin: "/bin/sh", Args: []string{"-c", script}, Dir: work,
			In: userTTY, Out: userTTY, Errout: userTTY, Program: "sh", Status: status,
			Follow: func(ctx context.Context, end <-chan struct{}) error {
				select {
				case <-ctx.Done():
				case <-end:
				}
				return nil
			},
		})
	}()

	if _, err := user.WriteString("from the keyboard\r"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, filepath.Join(work, "typed"), "from the keyboard")

	// Before a session streams, the pipe is named after the PID; then
	// after the session.
	waitExists(t, filepath.Join(sockets, "inbox", strconv.Itoa(os.Getpid())+".sock"))
	status.sessionStarted("0a1b2c3d-session")
	pipe := filepath.Join(sockets, "inbox", "0a1b2c3d-session.sock")
	c, err := (&net.Dialer{}).DialContext(t.Context(), "unix", pipe)
	if err != nil {
		t.Fatalf("connect to the inbox: %v", err)
	}
	if _, err := c.Write([]byte("from the inbox\n")); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	waitFor(t, filepath.Join(work, "inbox"), "from the inbox")

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Launch: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Launch did not return after the agent exited")
	}
	if _, err := os.Lstat(pipe); !os.IsNotExist(err) {
		t.Errorf("the inbox pipe is still there after the run: %v", err)
	}
}

func waitFor(t *testing.T, path, want string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := os.ReadFile(path)
		if err == nil && string(got) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s = %q (%v), want %q", filepath.Base(path), got, err, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitExists(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Lstat(path); err == nil {
			return
		} else if time.Now().After(deadline) {
			t.Fatalf("%s: %v", path, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
