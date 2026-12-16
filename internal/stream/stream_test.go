package stream

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

// The agent commands' synopses, as their -h starts them.
const (
	claudeUsage   = "entire stream claude [--share] [--context NAME] [-- claude-args...]"
	piUsage       = "entire stream pi [--share] [--context NAME] [-- pi-args...]"
	codexUsage    = "entire stream codex [--share] [--context NAME] [-- codex-args...]"
	openCodeUsage = "entire stream opencode [--share] [--context NAME] [-- opencode-args...]"
)

// listCmd is entire stream list.
const listCmd = "list"

// agentHelpCmd is entire stream agent-help.
const agentHelpCmd = "agent-help"

// entire stream itself (no command, -h, help) only lists the subcommands; each command's -h (and help <command>) describes
// it, its flags (--context, not on version; list's --live ones) and its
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
	const contextFlag = "context"
	const logs = ".entire/tmp/logs/"
	const shareFlag = "share"
	streaming := []string{contextFlag, shareFlag} // the agent commands' flags
	top := []string{"entire stream <agent>:<session-id>", "entire stream claude -- --resume <id>", "entire stream pi -- --session <id>", "entire stream codex -- resume <id>", "entire stream [command]", "Run an agent here and stream its session:\n  claude ", "Other commands:\n  agent-guide "}
	for _, c := range []string{claude.Name, pi.Name, droid.Name, cursor.Name, codex.Name, opencode.Name, attachCmd, shareCmd, listCmd, versionCmd, agentGuideCmd, initAgentsCmd} {
		top = append(top, "\n  "+c+" ")
	}
	topFlags := []string{"h"} // cobra's -h, --help
	helps := map[string]struct {
		text  string
		want  []string
		flags []string // the flags it lists
	}{
		"(no command)":   {run(), top, topFlags},
		"-h":             {run("-h"), top, topFlags},
		"help":           {run("help"), top, topFlags},
		"help pi":        {run("help", "pi"), []string{piUsage, "Runs Pi in this terminal"}, streaming},
		"claude -h":      {run("claude", "-h"), []string{claudeUsage, "-- --resume <session-id>", "-- --continue", "Log: .entire/tmp/logs/claude-"}, streaming},
		"pi -h":          {run("pi", "-h"), []string{piUsage, "--continue", logs}, streaming},
		"codex -h":       {run("codex", "-h"), []string{codexUsage, "resume <session-id>", "resume --last", "saves in its home", logs}, streaming},
		"opencode -h":    {run("opencode", "-h"), []string{openCodeUsage, "-- --session <session-id>", "-- --continue", ".entire/tmp/opencode/", "Log: .entire/tmp/logs/opencode-"}, streaming},
		"attach -h":      {run(attachCmd, "-h"), []string{attachUsage, "CLAUDE_CODE_SESSION_ID", "entire stream list --unstreamed", "--detach", shareArg}, strings.Fields(contextFlag + " detach " + shareFlag)},
		"list -h":        {run("list", "-h"), []string{listUsage, "claude:<session-id>", "pi:<session-id>", "codex:<session-id>", "opencode:<session-id>", liveArg}, strings.Fields(contextFlag + " json live touching unstreamed")},
		"share -h":       {run(shareCmd, "-h"), []string{shareUsage, "Anyone with the link", "--off"}, strings.Fields(contextFlag + " off")},
		"version -h":     {run("version", "-h"), []string{versionUsage, logs}, nil},
		"agent-guide -h": {run(agentGuideCmd, "-h"), []string{"entire stream agent-guide", "Writes nothing"}, nil},
		"init-agents -h": {run(initAgentsCmd, "-h"), []string{"entire stream init-agents [--pi] [--remove]", "AGENTS.md and CLAUDE.md", "no agent's settings", agentguide.PiExtensionFile}, []string{"pi", "remove"}},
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
	}
}

// agent-help tells an agent how to call every command: the list, then each
// command's own help (usage, flags, examples), as text or --json;
// agent-help <command> is that command's help.
func TestAgentHelpHasEveryCommandsHelp(t *testing.T) {
	t.Parallel()
	run := func(args ...string) (string, error) {
		var out, errout bytes.Buffer
		err := Run(t.Context(), args, strings.NewReader(""), &out, &errout)
		return out.String() + errout.String(), err
	}
	must := func(args ...string) string {
		t.Helper()
		text, err := run(args...)
		if err != nil {
			t.Fatalf("%q: %v", args, err)
		}
		return text
	}
	var decoded struct {
		Name string `json:"name"`
		Help string `json:"help"`
	}
	if err := json.Unmarshal([]byte(must(agentHelpCmd, "--json")), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Name != "stream" {
		t.Errorf("agent-help --json name = %q", decoded.Name)
	}
	// The agents' guide comes first: when to use entire stream.
	top := "When to use:\n\n" + agentguide.Guide + "\n" + must("-h")
	for name, text := range map[string]string{agentHelpCmd: must(agentHelpCmd), "agent-help --json": decoded.Help} {
		if !strings.HasPrefix(text, top) {
			t.Errorf("%s does not start with the guide and entire stream -h:\n%s", name, text)
		}
		for _, cmd := range []string{claude.Name, pi.Name, droid.Name, cursor.Name, codex.Name, listCmd, versionCmd, agentGuideCmd, initAgentsCmd} {
			if own := must(cmd, "-h"); !strings.Contains(text, "## entire stream "+cmd+"\n\n"+own) {
				t.Errorf("%s lacks %s's help:\n%s", name, cmd, text)
			}
		}
		if !strings.Contains(text, "entire stream claude -- --resume <session-id>") || strings.Contains(text, "agent-help\n") {
			t.Errorf("%s:\n%s", name, text)
		}
	}
	if got, want := must(agentHelpCmd, claude.Name), must(claude.Name, "-h"); got != want {
		t.Errorf("agent-help claude = %q, want claude -h %q", got, want)
	}
	// agent-help's own help is the whole help; --json goes anywhere.
	full := must(agentHelpCmd)
	for _, args := range [][]string{{agentHelpCmd, "-h"}, {agentHelpCmd, "--help"}, {agentHelpCmd, "help"}} {
		if got := must(args...); got != full {
			t.Errorf("%q is not agent-help's help:\n%s", args, got)
		}
	}
	var claudeJSON struct {
		Help string `json:"help"`
	}
	if err := json.Unmarshal([]byte(must(agentHelpCmd, "--json", claude.Name)), &claudeJSON); err != nil {
		t.Fatal(err)
	}
	if want := must(claude.Name, "-h"); claudeJSON.Help != want {
		t.Errorf("agent-help --json claude = %q, want claude -h", claudeJSON.Help)
	}
	if _, err := run(agentHelpCmd, "nope"); err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Errorf("agent-help nope: err = %v", err)
	}
}

// The commands that launch an agent, and only those, start
// the self-update (temporary, see selfupdate), as on the old command.
func TestSelfUpdateRunsBeforeTheAgentCommands(t *testing.T) {
	t.Parallel()
	root := newRootCmd(strings.NewReader(""), io.Discard, io.Discard)
	want := []string{claude.Name, codex.Name, cursor.Name, droid.Name, opencode.Name, pi.Name}
	var got []string
	for _, cmd := range root.Commands() {
		if cmd.PreRun != nil {
			got = append(got, cmd.Name())
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("self-update before %q, want %q", got, want)
	}
}

// A command's -h, before "--", runs nothing, so it starts no self-update;
// after "--" it is the agent's.
func TestAsksHelp(t *testing.T) {
	t.Parallel()
	for args, want := range map[string]bool{
		"-h": true, "--help": true, "-help": true, "--context x -h": true,
		"": false, "-- -h": false, "--context x": false, "-- --help": false,
	} {
		if got := asksHelp(strings.Fields(args)); got != want {
			t.Errorf("asksHelp(%q) = %v, want %v", args, got, want)
		}
	}
}
