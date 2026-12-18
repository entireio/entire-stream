package stream

import (
	"os"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A --context (or ENTIRE_CONTEXT) naming a login that isn't saved is
// refused before the agent starts, as a missing login is: it never becomes
// a session that runs with nothing sent, retrying a token that can't come.
func TestUnknownContextRefusedBeforeLaunch(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	c := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	t.Setenv("ENTIRE_TEST_UNKNOWN_CONTEXT", "nope")
	var out streamtest.SyncBuffer
	err := Run(t.Context(), append([]string{c.Command, "--context", "nope"}, c.Args...), strings.NewReader(""), &out, &out)
	if err == nil || !strings.Contains(err.Error(), "not saved") || !strings.Contains(err.Error(), "entire auth contexts") {
		t.Fatalf("err = %v (%s), want the unsaved context refused with the CLI's guidance", err, out.String())
	}
	if _, statErr := os.Stat(c.ArgsFile); statErr == nil {
		t.Fatal("claude was launched")
	}
}
