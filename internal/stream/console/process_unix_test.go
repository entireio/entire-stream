//go:build unix

package console

import (
	"os"
	"runtime"
	"testing"
)

// The test process runs; pid 0 and a pid that can't exist don't.
func TestProcessRunning(t *testing.T) {
	t.Parallel()
	if !processRunning(os.Getpid()) {
		t.Fatal("this process doesn't run")
	}
	if processRunning(0) || processRunning(1<<30) {
		t.Fatal("a process that can't exist runs")
	}
}

// A zombie is not running (Linux; a container without an init leaves them).
func TestZombieIsGone(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("/proc is Linux's")
	}
	if zombie(os.Getpid()) {
		t.Fatal("this process is no zombie")
	}
}
