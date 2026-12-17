//go:build windows

package agentrun

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestSleepHelper is re-executed by the tests below as a process that runs
// until it is ended.
func TestSleepHelper(_ *testing.T) {
	if os.Getenv("ENTIRE_TEST_SLEEP") != "1" {
		return
	}
	time.Sleep(time.Minute)
}

func sleeper(t *testing.T) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSleepHelper$")
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_SLEEP=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) //nolint:errcheck // gone already, mostly
	return cmd
}

// A process that has exited reads as gone even while a handle to it stays
// open (where os.FindProcess still succeeds): the host watch must not take
// an exited host for running.
func TestProcessRunningSeesAnExitedProcess(t *testing.T) {
	cmd := sleeper(t)
	pid := cmd.Process.Pid
	h, err := syscall.OpenProcess(processQueryLimitedInformation, false, uint32(pid))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.CloseHandle(h) //nolint:errcheck // a query handle
	if !processRunning(pid) {
		t.Fatal("a running process reads as gone")
	}
	_ = cmd.Process.Kill() //nolint:errcheck // checked below
	_ = cmd.Wait()         //nolint:errcheck // killed
	if processRunning(pid) {
		t.Fatal("an exited process, its handle still open, reads as running")
	}
	if processRunning(0) || processRunning(-1) {
		t.Fatal("pid 0 or -1 reads as running")
	}
}

// On Windows stop ends an attach (the stream left open) and refuses to
// close one: there is no signal for that.
func TestSignalAttachOnWindows(t *testing.T) {
	cmd := sleeper(t)
	pid := cmd.Process.Pid
	err := signalAttach(pid, true)
	if err == nil || !strings.Contains(err.Error(), "isn't supported on Windows") {
		t.Fatalf("close: err = %v, want it refused", err)
	}
	if !processRunning(pid) {
		t.Fatal("a refused close ended the attach")
	}
	if err := signalAttach(pid, false); err != nil {
		t.Fatalf("stop: %v", err)
	}
	_ = cmd.Wait() //nolint:errcheck // killed
	if processRunning(pid) {
		t.Fatal("stop left the attach running")
	}
}
