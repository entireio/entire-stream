//go:build unix

package opencode

import (
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// cliCancelGrace is how long the entire CLI waits, after a Ctrl-C, before
// it kills the plugin it runs (cmd/entire/cli/plugin.go's
// pluginCancelGrace).
const cliCancelGrace = 5 * time.Second

// waitFile waits until path exists.
func waitFile(t *testing.T, path string, term *streamtest.SyncBuffer) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for _, err := os.Stat(path); err != nil; _, err = os.Stat(path) {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear\n%s", path, term.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A Ctrl-C (SIGINT) while the session's last export hangs, pressed again
// just after opencode quit or reaching it while it runs (before its TUI
// took the terminal): the stream doesn't wait for the export past what the
// entire CLI allows (the terminal sent it the Ctrl-C too, and it kills
// this process 5 s later). The export is cut, the session closed with what
// was streamed, and the status log says its last changes were not
// exported.
func TestOpenCodeCtrlCClosesInTime(t *testing.T) {
	for _, v := range openCodeVersions {
		for _, when := range []string{"after exit", "while it runs"} {
			t.Run(v.version+" "+when, func(t *testing.T) {
				ctrlCClosesInTime(t, v, when == "while it runs")
			})
		}
	}
}

func ctrlCClosesInTime(t *testing.T, v openCodeVersion, running bool) {
	ch := make(chan os.Signal, 8)
	signal.Notify(ch, syscall.SIGINT) // sent to this process below
	t.Cleanup(func() { signal.Stop(ch) })
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	tmp := t.TempDir()
	exited, ready, quit := filepath.Join(tmp, "exited"), filepath.Join(tmp, "ready"), filepath.Join(tmp, "quit")
	wait := ""
	if running { // opencode quits once the Ctrl-C was sent
		wait = "touch '" + ready + "'\nwhile [ ! -f '" + quit + "' ]; do sleep 0.02; done\n"
	}
	o := streamtest.NewFakeOpenCode(t, v.version, `list "`+v.id+`@$P@5"
export_as `+v.id+` `+v.first+`
touch_db
wait_log `+v.id+` 2
export_as `+v.id+` `+v.grown+`
hold_exports
touch_db
`+wait+`touch '`+exited+`'
`)
	liveEnv(t, dir, o, api)
	var term streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(t.Context(), []string{"--", openCodePromptOption, "hi"}, strings.NewReader(""), &term, &term)
	}()
	if running {
		waitFile(t, ready, &term)
	} else {
		waitFile(t, exited, &term)
		time.Sleep(100 * time.Millisecond)
	}
	sent := time.Now()
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	if running {
		time.Sleep(100 * time.Millisecond)
		if err := os.WriteFile(quit, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("err = %v\n%s", err, term.String())
		}
	case <-time.After(40 * time.Second):
		t.Fatal("entire stream opencode did not return")
	}
	took := time.Since(sent)
	t.Logf("returned %v after the Ctrl-C", took)
	if took >= cliCancelGrace {
		t.Errorf("returned %v after the Ctrl-C: the entire CLI kills it after %v\n%s", took, cliCancelGrace, streamtest.StatusLogs(t, dir))
	}
	if got := in.Stored(v.id); len(got) == 0 || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session closed\n%s", got, streamtest.StatusLogs(t, dir))
	}
	if log := streamtest.StatusLogs(t, dir); !strings.Contains(log, "cut short") || !strings.Contains(log, "last export failed") {
		t.Errorf("the status log does not say the last export was cut:\n%s", log)
	}
}
