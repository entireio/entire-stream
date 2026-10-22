package livecmd

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The help (entire live -h, agent-help, --json too, and each command's -h)
// describes claude, attach and list, their only flag (--context, not on
// list) and their environment, and nothing of hooks or the removed flags.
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
	env := []string{apiEnv, repoIDEnv, claudeHomeEnv, "ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR", "ENTIRE_CONTEXT", "from PATH", "git root of the current folder"}
	streaming := []string{"context"} // claude's and attach's flags
	both := slices.Concat(streaming, streaming)
	all := slices.Concat([]string{claudeUsage, attachUsage, listUsage, continueOption, "stream.log"}, env)
	helps := map[string]struct {
		text  string
		want  []string
		flags []string // the flags it lists
	}{
		"-h":                {run("-h"), all, both},
		"agent-help":        {run("agent-help"), all, both},
		"agent-help --json": {decoded.Help, all, both},
		"claude -h":         {run("claude", "-h"), slices.Concat([]string{claudeUsage, "--session-id", continueOption, "stream.log"}, env), streaming},
		"attach -h":         {run("attach", "-h"), slices.Concat([]string{attachUsage, "Ctrl-C"}, env), streaming},
		"list -h":           {run("list", "-h"), slices.Concat([]string{listUsage}, env), nil},
	}
	flagLine := regexp.MustCompile(`(?m)^  -([a-z][a-z-]*)`)
	oldEnv := regexp.MustCompile(`ENTIRE_LIVE\b`) // the hooks' opt-in variable
	for name, h := range helps {
		for _, want := range h.want {
			if !strings.Contains(h.text, want) {
				t.Errorf("%s does not mention %q:\n%s", name, want, h.text)
			}
		}
		var flags []string
		for _, m := range flagLine.FindAllStringSubmatch(h.text, -1) {
			flags = append(flags, m[1])
		}
		if !slices.Equal(flags, h.flags) {
			t.Errorf("%s lists flags %q, want %q:\n%s", name, flags, h.flags, h.text)
		}
		for _, gone := range []string{"hook", "consent", "no-launch", "--viewer", "--api", "--repo-id", "--cwd"} {
			if strings.Contains(strings.ToLower(h.text), strings.ToLower(gone)) {
				t.Errorf("%s still mentions %q", name, gone)
			}
		}
		if oldEnv.MatchString(h.text) {
			t.Errorf("%s still mentions ENTIRE_LIVE", name)
		}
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
