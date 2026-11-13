package agentrun

import (
	"context"
	"os"
	"testing"

	"github.com/entireio/entire-stream/internal/claude"
)

// claudeNoteHook is a NoteHook as entire stream claude fills it (its
// package can't be imported here), for the socket's tests.
var claudeNoteHook = NoteHook{
	Events:   []string{claude.UserPromptSubmit, claude.PostToolUse},
	MaxInput: claude.MaxHookInput,
	Accept:   claude.HookInMainAgent,
	Write:    claude.WriteHookContext,
}

// TestMain runs the heads-up subcommand (claudeNoteHook) when a test's hook
// runs this program (os.Executable: the test binary), and keeps tests from
// showing desktop notifications.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == HeadsUpCmd {
		_ = claudeNoteHook.Run(os.Args[2:], os.Stdin, os.Stdout) //nolint:errcheck // it always succeeds
		os.Exit(0)
	}
	notifyRun = func(context.Context, string, ...string) error { return nil }

	os.Exit(m.Run())
}
