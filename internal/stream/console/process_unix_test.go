//go:build unix

package console

import (
	"os"
	"runtime"
	"testing"
)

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
