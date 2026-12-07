//go:build unix

package console

import (
	"os"
	"os/exec"
	"testing"
)

// exitedProcess is the pid of a process that ran and ended: this test
// binary, started to run no test.
func exitedProcess(t *testing.T) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$") //nolint:noctx // ourselves
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	return cmd.Process.Pid
}

// The test process runs; pid 0, a pid that can't exist and one that ended
// don't.
func TestProcessRunning(t *testing.T) {
	t.Parallel()
	if !processRunning(os.Getpid()) {
		t.Fatal("this process doesn't run")
	}
	if processRunning(0) || processRunning(1<<30) {
		t.Fatal("a process that can't exist runs")
	}
	if processRunning(exitedProcess(t)) {
		t.Fatal("a process that ended runs")
	}
}
