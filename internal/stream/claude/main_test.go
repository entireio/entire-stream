package claude

import (
	"os"
	"testing"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// TestMain runs the heads-up subcommand when the hooks of a test's
// `entire stream claude` run this program (os.Executable: the test binary),
// and keeps tests from reading the system's Claude settings. (LiveEnv's
// PATH keeps them from showing desktop notifications.)
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == agentrun.HeadsUpCmd {
		_ = HeadsUp(os.Args[2:], os.Stdin, os.Stdout) //nolint:errcheck // it always succeeds
		os.Exit(0)
	}
	hooksOff = func(agent.Config) string { return "" } // never the system's managed settings

	os.Exit(m.Run())
}
