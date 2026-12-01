package streamtest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// isolateRunDir gives the console's per-user folder (agentrun.RunDir) a
// temporary home short enough for a socket's path, and stops at the
// test's end every session host it registered there, so no test leaves a
// host running.
func isolateRunDir(t *testing.T) {
	t.Helper()
	dir, err := os.MkdirTemp("", "es") //nolint:usetesting // t.TempDir's paths are too long for a socket
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", dir)
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Cleanup(func() {
		stopHosts(t, dir)
		_ = os.RemoveAll(dir)
	})
}

// stopHosts ends the hosts registered under dir: SIGTERM (a host ends its
// session on it), then SIGKILL after 15 s, which fails the test.
func stopHosts(t *testing.T, dir string) {
	t.Helper()
	entries, _ := filepath.Glob(filepath.Join(dir, "entire-stream*", "hosts", "*.json")) //nolint:errcheck // a bad pattern can't happen
	for _, path := range entries {
		data, err := os.ReadFile(path)
		var e struct {
			PID int `json:"pid"`
		}
		if err != nil || json.Unmarshal(data, &e) != nil || e.PID <= 0 || e.PID == os.Getpid() || !alive(e.PID) {
			continue
		}
		terminate(e.PID)
		deadline := time.Now().Add(15 * time.Second)
		for alive(e.PID) && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if alive(e.PID) {
			kill(e.PID)
			t.Errorf("session host %d did not end on SIGTERM", e.PID)
		}
	}
}
