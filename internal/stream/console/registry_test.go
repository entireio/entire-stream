//go:build unix

package console

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

// The registry finds a running host and ignores one whose process is gone.
func TestRegistryIgnoresAHostThatIsGone(t *testing.T) {
	if err := Supported(); err != nil {
		t.Skip(err)
	}
	shortRunDir(t)
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	socket := socketPath(dir, testSession)
	release, err := claimSocket(socket) // as a running host holds it
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, Socket: socket, PID: os.Getpid(), Started: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if e, ok := findHost(testSession); !ok || e.PID != os.Getpid() {
		t.Fatalf("findHost = %+v, %v", e, ok)
	}
	gone := exitedProcess(t)
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, Socket: socket, PID: gone}); err != nil {
		t.Fatal(err)
	}
	if _, ok := findHost(testSession); ok {
		t.Fatal("a host whose process is gone was found")
	}
}

// exitedProcess returns the pid of a child process that already exited.
func exitedProcess(t *testing.T) int {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	return cmd.Process.Pid
}
