package livecmd

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// The help (entire live -h, agent-help, --json too, and each command's -h)
// describes claude, attach and list with their flags, and nothing of hooks.
func TestHelpDescribesTheCommands(t *testing.T) {
	t.Parallel()
	run := func(args ...string) string {
		var out, errout bytes.Buffer
		if err := Run(t.Context(), args, strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
		return out.String() + errout.String() // -h writes to stderr
	}
	var decoded struct {
		Help string `json:"help"`
	}
	if err := json.Unmarshal([]byte(run("agent-help", "--json")), &decoded); err != nil {
		t.Fatal(err)
	}
	const context, viewer = "-context", "-viewer"
	all := []string{claudeUsage, attachUsage, listUsage, "-cwd", "-claude-config-dir", context, "-api", "-repo-id", "-entire", viewer, "-claude BIN", continueOption, "stream.log"}
	helps := map[string]struct {
		text string
		want []string
	}{
		"-h":                {run("-h"), all},
		"agent-help":        {run("agent-help"), all},
		"agent-help --json": {decoded.Help, all},
		"claude -h":         {run("claude", "-h"), []string{claudeUsage, "-claude BIN", context, viewer, "--session-id", continueOption, "stream.log"}},
		"attach -h":         {run("attach", "-h"), []string{attachUsage, context, "-api", viewer, "Ctrl-C"}},
		"list -h":           {run("list", "-h"), []string{listUsage, "-cwd", "-claude-config-dir"}},
	}
	for name, h := range helps {
		for _, want := range h.want {
			if !strings.Contains(h.text, want) {
				t.Errorf("%s does not mention %q:\n%s", name, want, h.text)
			}
		}
		for _, gone := range []string{"hook", "ENTIRE_LIVE", "consent", "no-launch"} {
			if strings.Contains(strings.ToLower(h.text), strings.ToLower(gone)) {
				t.Errorf("%s still mentions %q", name, gone)
			}
		}
	}
	if list := helps["list -h"].text; strings.Contains(list, context) {
		t.Errorf("list takes credential flags:\n%s", list)
	}
}

// The hook commands are gone.
func TestHookCommandsAreGone(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"hook"}, {"hooks", "install"}, {"hooks", "uninstall"}} {
		var out, errout bytes.Buffer
		err := Run(t.Context(), args, strings.NewReader(""), &out, &errout)
		if err == nil || !strings.Contains(err.Error(), "unknown subcommand") {
			t.Errorf("%q: err = %v, want an unknown subcommand", args, err)
		}
	}
}
