package claude

import (
	"bytes"
	"os"
	"testing"
)

func TestLineModel(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ line, want string }{
		{`{"type":"assistant","message":{"model":"claude-opus-5-5","role":"assistant","content":[]}}`, "claude-opus-5-5"},
		{`{"type":"assistant","message":{"model":"<synthetic>","content":[]}}`, ""},
		{`{"type":"user","message":{"role":"user","content":"hi","model":"x"}}`, ""},
		{`{"type":"assistant","message":{"content":[]}}`, ""},
		{`not json "model"`, ""},
		{``, ""},
	} {
		if got := lineModel([]byte(c.line + "\n")); got != c.want {
			t.Errorf("lineModel(%s) = %q, want %q", c.line, got, c.want)
		}
	}
}

// A real transcript names one model; its <synthetic> line gives none.
func TestLineModelOnTranscript(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../sessionsource/testdata/claude_full2.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	models := map[string]bool{}
	for _, line := range bytes.Split(data, []byte("\n")) {
		if m := lineModel(line); m != "" {
			models[m] = true
		}
	}
	if len(models) != 1 || !models["claude-opus-4-6"] {
		t.Fatalf("models = %v, want only claude-opus-4-6", models)
	}
}
