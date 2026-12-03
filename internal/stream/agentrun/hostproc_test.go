package agentrun

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// lastLine reads only the log's tail, and finds its last line there.
func TestLastLineReadsTheTail(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "claude-x.log")
	big := strings.Repeat(strings.Repeat("x", 99)+"\n", 20000) // 2 MB of earlier runs
	if err := os.WriteFile(path, []byte(big+"start: claude not found\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := lastLine(path); got != "start: claude not found" {
		t.Fatalf("lastLine = %q", got)
	}
	long := strings.Repeat("y", 3000)
	if err := os.WriteFile(path, []byte("one\n"+long), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := lastLine(path); got != long[:500] {
		t.Fatalf("lastLine = %d bytes, want the last line's first 500", len(got))
	}
	if err := os.WriteFile(path, []byte("only"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := lastLine(path); got != "only" {
		t.Fatalf("lastLine = %q", got)
	}
	if got := lastLine(filepath.Join(dir, "none.log")); got != "no log" {
		t.Fatalf("lastLine = %q", got)
	}
}
