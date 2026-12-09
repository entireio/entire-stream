package claude

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadWindowRecord(t *testing.T) {
	home := t.TempDir()
	if _, ok, err := ReadWindowRecord(home, 42); ok || err != nil {
		t.Fatalf("no sessions folder: ok %v, err %v", ok, err)
	}
	if err := os.MkdirAll(filepath.Join(home, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ReadWindowRecord(home, 42); ok || err != nil {
		t.Fatalf("no record: ok %v, err %v", ok, err)
	}
	write := func(pid, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(home, "sessions", pid+".json"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("42", `{"pid":42,"sessionId":"s1","kind":"interactive","entrypoint":"cli","cwd":"/x"}`)
	rec, ok, err := ReadWindowRecord(home, 42)
	if !ok || err != nil || rec.SessionID != "s1" || !rec.Interactive() {
		t.Fatalf("record: %+v, ok %v, err %v", rec, ok, err)
	}
	for body, want := range map[string]bool{
		`{"sessionId":"s1","kind":"interactive","entrypoint":"claude-desktop"}`: true,
		`{"kind":"interactive","entrypoint":"claude-desktop"}`:                  false,
		`{"sessionId":"s1","kind":"bg","entrypoint":"claude-desktop"}`:          false,
		`{"sessionId":"s1","kind":"interactive","entrypoint":"sdk-cli"}`:        false, // claude -p
		`{"sessionId":"s1","kind":"bg","entrypoint":"cli"}`:                     false, // a background agent
	} {
		write("43", body)
		rec, _, err := ReadWindowRecord(home, 43)
		if err != nil || rec.Interactive() != want {
			t.Errorf("%s: interactive %v, err %v", body, rec.Interactive(), err)
		}
	}
	write("44", `not json`)
	if _, _, err := ReadWindowRecord(home, 44); err == nil {
		t.Error("a broken record read without error")
	}
}
