package claudehooks

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestMergePreservesAndRemovesOnlyObserver(t *testing.T) {
	t.Parallel()
	before := []byte(`{"permissions":{"allow":["Bash(git status)"]},"future":true,"hooks":{"Stop":[{"matcher":"","futureGroup":"keep","hooks":[{"type":"command","command":"entire hooks claude-code stop","futureEntry":42},{"type":"command","command":"entire stream hook","timeout":2}]}],"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"my-security-hook"}]}]}}`)
	installed, err := Merge(before, true)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := complete(installed); err != nil || !ok {
		t.Fatalf("not complete: %v", err)
	}
	again, err := Merge(installed, true)
	if err != nil || !bytes.Equal(installed, again) {
		t.Fatalf("not idempotent: %v", err)
	}
	removed, err := Merge(installed, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"futureGroup", "futureEntry", "entire hooks claude-code stop", "my-security-hook", "permissions", "future"} {
		if !bytes.Contains(removed, []byte(want)) {
			t.Errorf("lost %s: %s", want, removed)
		}
	}
	if bytes.Contains(removed, []byte(Command)) {
		t.Fatal("observer hook remains")
	}
	again, err = Merge(removed, false)
	if err != nil || !bytes.Equal(removed, again) {
		t.Fatal("uninstall not idempotent")
	}
	var decoded map[string]any
	if err := json.Unmarshal(removed, &decoded); err != nil {
		t.Fatal(err)
	}
	hooks, ok := decoded["hooks"].(map[string]any)
	if !ok || len(hooks) != 2 {
		t.Fatalf("left generated event groups: %s", removed)
	}
}

func TestMalformedConfigIsNotOverwritten(t *testing.T) {
	t.Parallel()
	for _, data := range []string{`null`, `[]`, `{"hooks":null}`, `{"hooks":{"Stop":null}}`, `{"hooks":{"Stop":{}}}`, `{"hooks":{"Stop":[{"hooks":null}]}}`, `{"hooks":{"Stop":[3]}}`, `{`} {
		if _, err := Merge([]byte(data), true); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}
