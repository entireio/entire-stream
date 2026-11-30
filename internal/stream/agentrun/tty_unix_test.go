//go:build unix

package agentrun

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
)

// fakeInbox is an Inbox the test sends on.
type fakeInbox struct {
	messages chan string
	closed   atomic.Bool
}

func (f *fakeInbox) Messages() <-chan string { return f.messages }
func (f *fakeInbox) Close() error            { f.closed.Store(true); return nil }

// With an inbox, the agent runs on a pseudo-terminal in front of the
// user's: the user's keys still reach it, each message is typed into it and
// submitted, and the inbox is closed when the agent exits.
func TestLaunchTypesInboxMessagesIntoTheAgent(t *testing.T) {
	work := t.TempDir()
	// The user's terminal.
	user, userTTY, err := pty.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer user.Close()
	defer userTTY.Close()
	go func() { _, _ = io.Copy(io.Discard, user) }() //nolint:errcheck // the agent's screen

	inbox := &fakeInbox{messages: make(chan string)}
	script := `IFS= read -r a; printf '%s' "$a" > typed; IFS= read -r b; printf '%s' "$b" > inbox`
	done := make(chan error, 1)
	go func() {
		done <- Launch(t.Context(), LaunchConfig{
			Bin: "/bin/sh", Args: []string{"-c", script}, Dir: work,
			In: userTTY, Out: userTTY, Errout: userTTY, Program: "sh",
			Status: NewStatus(io.Discard, "Claude", "claude", ""), Inbox: inbox,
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
	// The user's terminal is left blocking: it is the agent's screen too.
	if flags, err := unix.FcntlInt(userTTY.Fd(), unix.F_GETFL, 0); err != nil || flags&unix.O_NONBLOCK != 0 {
		t.Fatalf("the user's terminal is non-blocking (flags %#x, %v) while the agent runs", flags, err)
	}
	inbox.messages <- "from the \x1b[A\x03inbox"
	waitFor(t, filepath.Join(work, "inbox"), "from the [Ainbox") // Esc and Ctrl-C left out

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Launch: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Launch did not return after the agent exited")
	}
	if !inbox.closed.Load() {
		t.Error("the inbox is still open after the agent exited")
	}

	// The keys typed after are the terminal's again, not swallowed by a
	// copy left reading.
	if _, err := user.WriteString("after\n"); err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	go func() {
		buf := make([]byte, 64)
		n, _ := userTTY.Read(buf) //nolint:errcheck // checked by what arrives
		got <- string(buf[:n])
	}()
	select {
	case s := <-got:
		if s != "after\n" {
			t.Fatalf("the terminal read %q after the run, want %q", s, "after\n")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("keys typed after the run never reached the terminal: the key copy is still reading")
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
