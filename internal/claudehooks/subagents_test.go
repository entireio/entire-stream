package claudehooks

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestUpgradeAddsSubagentHooksWithoutReplacingUserHooks(t *testing.T) {
	t.Parallel()
	data, err := Merge(nil, true)
	if err != nil {
		t.Fatal(err)
	}
	root, hooks, err := parse(data)
	if err != nil {
		t.Fatal(err)
	}
	delete(hooks, "SubagentStart")
	hooks["SubagentStop"] = json.RawMessage(`[{"matcher":"Explore","hooks":[{"type":"command","command":"user-subagent-stop"}]}]`)
	root["hooks"], err = json.Marshal(hooks)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := json.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	if installed, err := complete(legacy); err != nil || installed {
		t.Fatalf("legacy settings treated as complete: %v %v", installed, err)
	}
	upgraded, err := Merge(legacy, true)
	if err != nil {
		t.Fatal(err)
	}
	if installed, err := complete(upgraded); err != nil || !installed {
		t.Fatalf("missing lifecycle hooks: %v %v", installed, err)
	}
	if !bytes.Contains(upgraded, []byte("user-subagent-stop")) {
		t.Fatal("replaced user's child stop hook")
	}
	removed, err := Merge(upgraded, false)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(removed, []byte(Command)) || !bytes.Contains(removed, []byte("user-subagent-stop")) {
		t.Fatal("uninstall did not preserve user's child hook")
	}
}
