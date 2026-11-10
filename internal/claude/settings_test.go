package claude

import (
	"strings"
	"testing"
)

// A hook's answer is Claude's hookSpecificOutput with the text as
// additionalContext.
func TestWriteHookContext(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	if err := WriteHookContext(&b, PostToolUse, `FYI "a.go"`); err != nil {
		t.Fatal(err)
	}
	if want := `{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"FYI \"a.go\""}}` + "\n"; b.String() != want {
		t.Fatalf("answer %s, want %s", b.String(), want)
	}
}
