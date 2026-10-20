package streamcmd

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const serverFlag = "--server"

// 'entire stream claude ARGS' starts the agent in this terminal, opted in
// with the observer's ENTIRE_STREAM and given ARGS, and exits as it did.
func TestLaunchAgent(t *testing.T) {
	dir := checkout(t)
	acp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Acp-Connection-Id", "c1")
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(acp.Close)
	bin := t.TempDir()
	seen := filepath.Join(t.TempDir(), "seen")
	script := "#!/bin/sh\nprintf '%s\\n%s\\n' \"$ENTIRE_STREAM\" \"$*\" > " + seen + "\nexit 3\n"
	if err := os.WriteFile(filepath.Join(bin, "claude"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	var out, stderr bytes.Buffer
	err := Run(t.Context(), []string{cwdFlag, dir, serverFlag, acp.URL, "--install-hooks", "claude", "--resume", "x"}, strings.NewReader(""), &out, &stderr, false)
	var exit interface{ ExitCode() int }
	if !errors.As(err, &exit) || exit.ExitCode() != 3 {
		t.Fatalf("Run = %v, want the agent's exit status 3; stderr:\n%s", err, &stderr)
	}
	data, err := os.ReadFile(seen)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 || !regexp.MustCompile(`^http://127\.0\.0\.1:\d+/hook#[0-9a-f]{64}$`).MatchString(lines[0]) || lines[1] != "--resume x" {
		t.Fatalf("agent saw %q, want ENTIRE_STREAM and its arguments", lines)
	}
}

// Only the agents that opt in with ENTIRE_STREAM can be started.
func TestLaunchUnknownAgent(t *testing.T) {
	dir := checkout(t)
	err := Run(t.Context(), []string{cwdFlag, dir, "codex"}, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}, false)
	if err == nil || !strings.Contains(err.Error(), `unexpected argument "codex"`) {
		t.Fatalf("Run = %v", err)
	}
}
