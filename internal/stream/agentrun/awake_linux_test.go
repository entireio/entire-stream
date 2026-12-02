package agentrun

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Stopping the inhibitor ends the command it runs too (systemd-inhibit's
// sleep infinity), not systemd-inhibit alone.
func TestKeepAwakeStopEndsTheInhibitorsChild(t *testing.T) {
	record := filepath.Join(t.TempDir(), "child")
	fake := streamtest.Script(t, "systemd-inhibit", "sleep 30 &\necho $! > '"+record+"'\nwait\n")
	t.Setenv("PATH", filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
	a := newKeepAwake("an agent", func(string) {})
	a.start()
	var child int
	streamtest.WaitFor(t, "the inhibitor's child", func() bool {
		data, err := os.ReadFile(record)
		if err != nil || !strings.HasSuffix(string(data), "\n") {
			return false
		}
		child, err = strconv.Atoi(strings.TrimSpace(string(data)))
		return err == nil
	})
	t.Cleanup(func() { _ = syscall.Kill(child, syscall.SIGKILL) }) //nolint:errcheck // it ended (the test passed)
	a.stop()
	streamtest.WaitFor(t, "the inhibitor's child to end", func() bool { return !processRunning(child) })
}
