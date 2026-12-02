package agentrun

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A socket nobody created is a gone host, on every OS (Windows' named
// errors included).
func TestAttachToAMissingSocketIsGone(t *testing.T) {
	dir, err := os.MkdirTemp("", "es") //nolint:usetesting // t.TempDir's paths are too long for a socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "x.sock")
	err = Attach(t.Context(), socket, "an agent", claudeProgram, strings.NewReader(""), io.Discard)
	if !errors.Is(err, ErrHostGone) {
		t.Fatalf("Attach = %v, want ErrHostGone", err)
	}
}
