package streamcmd

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The help (entire stream -h, agent-help, --json too, and each command's -h)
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
	streaming := []string{"context"} // claude's and attach's flags
	top := []string{claudeUsage, codexUsage, attachUsage, listUsage, versionUsage, "-h' for details", "built-in rules only"}
	helps := map[string]struct {
		text  string
		want  []string
		flags []string // the flags it lists
	}{
		"-h":                {run("-h"), top, streaming},
		"agent-help":        {run("agent-help"), top, streaming},
		"agent-help --json": {decoded.Help, top, streaming},
		"claude -h":         {run("claude", "-h"), []string{claudeUsage, "--resume <id>", "--continue", ".entire/tmp/logs/"}, streaming},
		"pi -h":             {run("pi", "-h"), []string{piUsage, "--continue", ".entire/tmp/logs/"}, streaming},
		"codex -h":          {run("codex", "-h"), []string{codexUsage, "resume <id>", "resume --last", "saves in its home", ".entire/tmp/logs/"}, streaming},
		"attach -h":         {run("attach", "-h"), []string{attachUsage, "pi:<session-id>", "codex:<session-id>", "Ctrl-C", "entire stream list"}, streaming},
		"list -h":           {run("list", "-h"), []string{listUsage, "claude:<session-id>", "pi:<session-id>", "codex:<session-id>"}, nil},
		"version -h":        {run("version", "-h"), []string{versionUsage, ".entire/tmp/logs/"}, nil},
	}
	flagLine := regexp.MustCompile(`(?m)^  -([a-z][a-z-]*)`)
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
