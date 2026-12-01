package agentrun

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if RunWatcherIfAsked() { // an agent's watcher
		os.Exit(0)
	}
	// StartAgent starts its watcher as this test binary, running no test.
	SetWatchExec(func() *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^$") //nolint:noctx // it outlives its starter, as a watcher does
		cmd.Env = append(os.Environ(), "GORACE="+strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))
		return cmd
	})
	os.Exit(m.Run())
}
