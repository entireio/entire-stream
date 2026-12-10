//go:build unix

package claude

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/console"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// deafClaude ignores SIGTERM and the end of its input, and leaves a child
// (that ignores SIGTERM too) in its process group; it writes its pid and
// its child's next to itself.
const deafClaude = `#!/bin/sh
trap '' TERM
echo $$ > "$0.pid"
sleep 1000 &
echo $! > "$0.child"
cat > /dev/null
exec sleep 1000
`

// alive reports whether pid runs: a zombie (on Linux, one nobody reaped)
// is gone.
func alive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat") // Linux only
	if err != nil {
		return true
	}
	rest := bytes.TrimSpace(stat[bytes.LastIndexByte(stat, ')')+1:])
	return !bytes.HasPrefix(rest, []byte("Z"))
}

// A Claude that ignores its input's end and SIGTERM, with a child in its
// process group: the console driver's End escalates (stdin closed, SIGTERM
// to the group, then SIGKILL to the group, each after its wait), Claude
// exits as stopped, and neither it nor its child is left.
func TestConsoleDriverKillsADeafClaudesGroup(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	bin := filepath.Join(dir, "claude")
	if err := os.WriteFile(bin, []byte(deafClaude), 0o700); err != nil {
		t.Fatal(err)
	}
	pidOf := func(name string) int {
		data, err := os.ReadFile(bin + "." + name)
		if err != nil {
			return 0
		}
		pid, _ := strconv.Atoi(strings.TrimSpace(string(data))) //nolint:errcheck // 0 is "not yet"
		return pid
	}
	t.Cleanup(func() { // whatever a failing test left
		for _, name := range []string{"pid", "child"} {
			if pid := pidOf(name); pid > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck // gone already is as good
			}
		}
	})
	d := &consoleDriver{bin: bin, dir: dir, endWait: 100 * time.Millisecond}
	if err := d.Start(func(console.Report) {}); err != nil {
		t.Fatal(err)
	}
	var claude, child int
	streamtest.WaitFor(t, "the deaf claude and its child", func() bool {
		claude, child = pidOf("pid"), pidOf("child")
		return claude > 0 && child > 0
	})
	if err := d.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-d.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("Claude still runs 10 s after End")
	}
	if x := d.Exit(); !x.Stopped {
		t.Fatalf("exit %+v: not the driver's stop", x)
	}
	streamtest.WaitFor(t, "Claude and its child to be gone", func() bool { return !alive(claude) && !alive(child) })
}
