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

// lastLine never follows a symbolic link, at the log or at its folder: a
// link planted there is no log, and what it points to is never read.
func TestLastLineRefusesLinks(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secret := filepath.Join(dir, "secret")
	if err := os.WriteFile(secret, []byte("not the session's log\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := filepath.Join(dir, "logs")
	if err := os.Mkdir(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(logs, "claude-x.log")
	if err := os.Symlink(secret, link); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	if got := lastLine(link); got != noLog {
		t.Fatalf("lastLine through a linked log = %q, want no log", got)
	}
	linkedDir := filepath.Join(dir, "linked")
	if err := os.Symlink(dir, linkedDir); err != nil {
		t.Fatal(err)
	}
	if got := lastLine(filepath.Join(linkedDir, "secret")); got != noLog {
		t.Fatalf("lastLine through a linked folder = %q, want no log", got)
	}
}
