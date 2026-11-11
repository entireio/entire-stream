package stream

import (
	"bytes"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// `entire stream version` prints the build; it takes no arguments.
func TestVersionCommand(t *testing.T) {
	t.Parallel()
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"version"}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), "entire-stream "+agentrun.Version()+"\n"; got != want {
		t.Errorf("version printed %q, want %q", got, want)
	}
	if err := Run(t.Context(), []string{"version", "extra"}, strings.NewReader(""), &out, &errout); err == nil {
		t.Error("version with an argument succeeded")
	}
}
