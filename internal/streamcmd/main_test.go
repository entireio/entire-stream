package streamcmd

import (
	"context"
	"os"
	"testing"

	"github.com/entireio/entire-stream/internal/claude"
)

// TestMain runs the heads-up subcommand when the hooks of a test's
// `entire stream claude` run this program (os.Executable: the test binary),
// and keeps tests from showing desktop notifications or reading the
// system's Claude settings.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == headsUpCmd {
		_ = runHeadsUp(os.Args[2:], os.Stdin, os.Stdout) //nolint:errcheck // it always succeeds
		os.Exit(0)
	}
	notifyRun = func(context.Context, string, ...string) error { return nil }
	hooksOff = func(claude.Config) string { return "" } // never the system's managed settings

	os.Exit(m.Run())
}

// shortTempDir is a new folder under /tmp, short enough for a socket path
// (t.TempDir under macOS's $TMPDIR can be too long).
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "es-") //nolint:usetesting // t.TempDir is under $TMPDIR, too long for a socket path on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}
