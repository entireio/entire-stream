package stream

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

// The agent commands' synopses, as their -h starts them.
const (
	claudeUsage = "entire stream claude [--context NAME] [-- claude-args...]"
	piUsage     = "entire stream pi [--context NAME] [-- pi-args...]"
)

// listCmd is entire stream list.
const listCmd = "list"

// entire stream itself (no command, -h, help, agent-help, --json too) only
// lists the subcommands; each command's -h (and help <command>) describes
// it, its only flag (--context, not on list or version) and its
// environment; none mentions hooks or the removed flags.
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
	top := []string{"entire stream [command]", "Run an agent here and stream its session:\n  claude ", "Other commands:\n  attach "}
	for _, c := range []string{claude.Name, pi.Name, droid.Name, cursor.Name, "attach", listCmd, versionCmd} {
		top = append(top, "\n  "+c+" ")
	}
	topFlags := []string{"h"} // cobra's -h, --help
	helps := map[string]struct {
		text  string
		want  []string
		flags []string // the flags it lists
	}{
		"(no command)":      {run(), top, topFlags},
		"-h":                {run("-h"), top, topFlags},
		"help":              {run("help"), top, topFlags},
		"agent-help":        {run("agent-help"), top, topFlags},
		"agent-help --json": {decoded.Help, top, topFlags},
		"help pi":           {run("help", "pi"), []string{piUsage, "Runs Pi in this terminal"}, streaming},
		"claude -h":         {run("claude", "-h"), []string{claudeUsage, "-- --resume <session-id>", "-- --continue", "Log: .entire/tmp/logs/claude-"}, streaming},
		"pi -h":             {run("pi", "-h"), []string{piUsage, "--continue", ".entire/tmp/logs/"}, streaming},
		"attach -h":         {run("attach", "-h"), []string{attachUsage, "pi:<session-id>", "Ctrl-C", "entire stream list"}, streaming},
		"list -h":           {run("list", "-h"), []string{listUsage, "claude:<session-id>", "pi:<session-id>"}, nil},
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
		if err == nil || !strings.Contains(err.Error(), "unknown command") {
			t.Errorf("%q: err = %v, want an unknown command", args, err)
		}
	}
}
