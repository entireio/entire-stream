package streamcmd

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/claudehooks"
)

// fakeCodex puts a `codex` on PATH whose daemon is not running, so Codex
// discovery fails without touching a real daemon.
func fakeCodex(t *testing.T) {
	t.Helper()
	bin := t.TempDir()
	script := "#!/bin/sh\necho '{\"status\":\"stopped\",\"socketPath\":\"/nonexistent\"}'\n"
	if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// Codex attachment never enters Claude configuration: outside a git
// checkout, with no Claude home or ENTIRE_STREAM, it reaches the daemon.
func TestCodexDispatchSkipsClaude(t *testing.T) {
	fakeCodex(t)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("ENTIRE_STREAM", "")
	t.Chdir(t.TempDir())
	var out, errout bytes.Buffer
	err := Run(t.Context(), []string{"codex:thread-1", "--plain", "--server", "http://127.0.0.1:1/acp"}, strings.NewReader(""), &out, &errout, false)
	if err == nil || !strings.Contains(err.Error(), "daemon") || strings.Contains(err.Error(), "checkout") {
		t.Fatalf("err = %v", err)
	}
	if _, statErr := os.Stat(".claude"); !os.IsNotExist(statErr) {
		t.Fatal("codex dispatch touched Claude settings")
	}
}

func TestClaudeIDAttachmentIsRefused(t *testing.T) {
	err := Run(t.Context(), []string{"claude:abc"}, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}, false)
	if err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("err = %v", err)
	}
}

// list is read-only and shows one provider when the other fails.
func TestListShowsClaudeWhenCodexFails(t *testing.T) {
	fakeCodex(t)
	dir := checkout(t)
	home := t.TempDir()
	resolved, err := claudehooks.Resolve(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	project := filepath.Join(home, "projects", regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(resolved.Repo, "-"))
	if err := os.MkdirAll(project, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(project, "sess-1.jsonl"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := Run(t.Context(), []string{"list", cwdFlag, dir, "--claude-config-dir", home}, strings.NewReader(""), &out, &bytes.Buffer{}, false); err != nil {
		t.Fatal(err)
	}
	s := out.String()
	for _, want := range []string{"claude sess-1", "transcript found; running state unknown", "use `entire stream`", "note: codex:"} {
		if !strings.Contains(s, want) {
			t.Fatalf("missing %q in:\n%s", want, s)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, ".claude")); !os.IsNotExist(err) {
		t.Fatal("list installed hooks")
	}
}
