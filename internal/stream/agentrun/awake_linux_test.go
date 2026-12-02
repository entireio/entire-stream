package agentrun

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Stopping the inhibitor ends the command it runs too (systemd-inhibit's
// cat), not systemd-inhibit alone.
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

// awakeHostEnv makes TestKeepAwakeHost a host that starts the inhibitor
// and waits to be killed.
const awakeHostEnv = "ENTIRE_STREAM_TEST_AWAKE_HOST"

// A host killed mid-turn (SIGKILL: nothing of it runs) leaves nothing of
// the inhibitor running: not systemd-inhibit, not the command it runs.
func TestKeepAwakeHostKilledEndsTheInhibitorsChild(t *testing.T) {
	record := filepath.Join(t.TempDir(), "child")
	// Like systemd-inhibit, the fake runs the command after its options,
	// with its own stdin.
	fake := streamtest.Script(t, "systemd-inhibit", "while [ \"${1#--}\" != \"$1\" ]; do shift; done\n"+
		"\"$@\" <&0 >/dev/null &\necho $! > '"+record+"'\nwait\n")
	host := exec.Command(os.Args[0], "-test.run=^TestKeepAwakeHost$") //nolint:noctx // killed below
	host.Env = append(os.Environ(), awakeHostEnv+"=1",
		"PATH="+filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Process.Kill(); _ = host.Wait() }) //nolint:errcheck // killed below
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
	if err := host.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = host.Wait() //nolint:errcheck // killed
	streamtest.WaitFor(t, "the inhibitor's child to end", func() bool { return !processRunning(child) })
}

// TestKeepAwakeHost is the host TestKeepAwakeHostKilledEndsTheInhibitorsChild
// kills; run by itself, it does nothing.
func TestKeepAwakeHost(t *testing.T) {
	if os.Getenv(awakeHostEnv) == "" {
		t.Skip("the host of another test")
	}
	newKeepAwake("an agent", func(string) {}).start()
	time.Sleep(time.Minute) // killed long before
}
