package stream

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func line(typ, promptID, text string) string {
	return string(encodeJSON(map[string]any{fieldType: typ, "sessionId": "s1", "promptId": promptID, fieldMessage: map[string]any{"content": text}})) + "\n"
}

func appendFile(t *testing.T, path, s string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(s); err != nil {
		t.Fatal(err)
	}
}

func previews(recs []Record) []string {
	var out []string
	for _, r := range recs {
		out = append(out, r.Preview)
	}
	return out
}

func TestTranscriptNextTurnBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s1.jsonl")
	// Existing history, and a record still being written at attach.
	partial := line("assistant", "", "old answer")
	appendFile(t, path, line("user", "p0", "old prompt")+partial[:10])
	r := &transcriptReader{path: path, session: "s1"}
	if err := r.start(); err != nil {
		t.Fatal(err)
	}
	// The running turn finishes after attach: not part of the stream.
	appendFile(t, path, partial[10:]+line("system", "", "")+line("user", "p0", "late old turn record"))
	recs, err := r.read(nil)
	if err != nil || len(recs) != 0 {
		t.Fatalf("before the next prompt: %v %v", previews(recs), err)
	}
	// The next prompt's hook arrives before its record, then the record and
	// a late write of the old turn interleave: forwarding starts at p1.
	appendFile(t, path, line("assistant", "", "stray old")+line("attachment", "", "x")+line("user", "p1", "new prompt"))
	appendFile(t, path, line("assistant", "", "new answer")[:20]) // partial: kept for later
	recs, err = r.read(map[string]bool{"p1": true})
	if err != nil || strings.Join(previews(recs), "|") != "new prompt" {
		t.Fatalf("after p1: %v %v", previews(recs), err)
	}
	appendFile(t, path, line("assistant", "", "new answer")[20:]+line("attachment", "", "snapshot"))
	recs, err = r.read(map[string]bool{"p1": true})
	if err != nil || strings.Join(previews(recs), "|") != "new answer" {
		t.Fatalf("completed line: %v %v", previews(recs), err)
	}
}

func TestTranscriptTruncationAndReplacementAreErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s1.jsonl")
	appendFile(t, path, line("user", "p0", "a")+line("user", "p0", "b"))
	r := &transcriptReader{path: path, session: "s1"}
	if err := r.start(); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := r.read(map[string]bool{"p1": true}); err == nil || !strings.Contains(err.Error(), "shrank") {
		t.Fatalf("truncation: %v", err)
	}
	r = &transcriptReader{path: path, session: "s1"}
	if err := r.start(); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, "new")
	appendFile(t, tmp, line("user", "p1", "x"))
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	if _, err := r.read(map[string]bool{"p1": true}); err == nil || !strings.Contains(err.Error(), "replaced") {
		t.Fatalf("replacement: %v", err)
	}
}

func TestHookReturnsPromptlyWithoutAStream(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	// A stale socket file whose stream is gone must not hold the hook up.
	path, err := socketPath(Ref{Provider: providerClaude, ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	Hook(strings.NewReader(`{"hook_event_name":"Stop","session_id":"s1","transcript_path":"/x/s1.jsonl","cwd":"/x"}`))
	if d := time.Since(start); d > 600*time.Millisecond {
		t.Fatalf("hook took %s", d)
	}
	d, err := readDiscovery("s1")
	if err != nil || d.TranscriptPath != "/x/s1.jsonl" || d.LastEvent != "Stop" {
		t.Fatalf("discovery %+v %v", d, err)
	}
	Hook(strings.NewReader(`{"hook_event_name":"SessionEnd","session_id":"s1"}`))
	if _, err := readDiscovery("s1"); err == nil {
		t.Fatal("ended session still listed")
	}
}

func TestHookReachesTheStreamAndStopIsIsolated(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	ctl, err := listenControl(Ref{Provider: providerClaude, ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	defer ctl.close()
	if _, err := listenControl(Ref{Provider: providerClaude, ID: "s1"}); err == nil || !strings.Contains(err.Error(), "already being streamed") {
		t.Fatalf("duplicate stream: %v", err)
	}
	other, err := listenControl(Ref{Provider: providerClaude, ID: "s2"})
	if err != nil {
		t.Fatal(err)
	}
	defer other.close()
	Hook(strings.NewReader(`{"hook_event_name":"Stop","session_id":"s1"}`))
	select {
	case raw := <-ctl.hooks:
		if !bytes.Contains(raw, []byte(`"Stop"`)) {
			t.Fatalf("hook payload %s", raw)
		}
	case <-time.After(time.Second):
		t.Fatal("hook did not reach the stream")
	}
	if err := Stop(io.Discard, Ref{Provider: providerClaude, ID: "s2"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-other.stop:
	case <-time.After(time.Second):
		t.Fatal("stop not delivered")
	}
	select {
	case <-ctl.stop:
		t.Fatal("stopping s2 stopped s1")
	default:
	}
	if len(ctl.hooks) != 0 || len(other.hooks) != 0 {
		t.Fatal("hook delivered to the wrong stream")
	}
}

func TestSetupClaudePreservesOtherHooks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.json")
	orig := `{"model":"x","hooks":{"Stop":[{"hooks":[{"type":"command","command":"other-tool stop"}]}],"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"guard"}]}]}}`
	if err := os.WriteFile(path, []byte(orig), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := SetupClaude(io.Discard, path, false); err != nil {
			t.Fatal(err)
		}
	}
	var doc struct {
		Model string                      `json:"model"`
		Hooks map[string][]map[string]any `json:"hooks"`
	}
	b := readJSON(t, path, &doc)
	if doc.Model != "x" || len(doc.Hooks["Stop"]) != 2 || len(doc.Hooks["UserPromptSubmit"]) != 1 || len(doc.Hooks["PreToolUse"]) != 1 {
		t.Fatalf("after setup x2: %s", b)
	}
	if err := SetupClaude(io.Discard, path, true); err != nil {
		t.Fatal(err)
	}
	doc.Hooks = nil
	b = readJSON(t, path, &doc)
	if len(doc.Hooks) != 2 || len(doc.Hooks["Stop"]) != 1 || strings.Contains(string(b), "hook claude") {
		t.Fatalf("after removal: %s", b)
	}
}

// shortTempDir keeps Unix socket paths under the OS limit.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "es-") //nolint:usetesting // t.TempDir paths are too long for Unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// A hooks section of an unexpected shape is refused, and the file is left
// exactly as it was.
func TestSetupClaudeRefusesMalformedHooks(t *testing.T) {
	for _, orig := range []string{`{"hooks":[1,2]}`, `{"hooks":{"Stop":{"x":1}}}`, `{"hooks":{"Stop":[3]}}`} {
		path := filepath.Join(t.TempDir(), "settings.json")
		if err := os.WriteFile(path, []byte(orig), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := SetupClaude(io.Discard, path, false); err == nil || !strings.Contains(err.Error(), "not changing it") {
			t.Fatalf("%s: %v", orig, err)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != orig {
			t.Fatalf("%s changed to %s (%v)", orig, b, err)
		}
	}
}

const fieldType = "type"

// readJSON decodes a JSON file into v and returns its bytes.
func readJSON(t *testing.T, path string, v any) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
	return b
}
