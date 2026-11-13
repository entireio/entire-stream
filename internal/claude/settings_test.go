package claude

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// ownSettings is the owner's --settings file in the tests.
const ownSettings = "s.json"

// testHooks is the heads-up hooks of a command naming its event.
func testHooks() map[string][]any {
	return HeadsUpHooks(func(event string) string { return "run --event " + event })
}

// settingsAt is where args has --settings (either form), as the caller's
// scan of claude's options finds it.
func settingsAt(args []string) []int {
	var at []int
	for i, a := range args {
		if a == SettingsOption || strings.HasPrefix(a, SettingsOption+"=") {
			at = append(at, i)
		}
	}
	return at
}

// withHooks is WithHooks at args' --settings, writing a merged file to
// merged.
func withHooks(args []string, dir string, merged string) ([]string, error) {
	out, _, err := WithHooks(args, settingsAt(args), dir, testHooks(), func(data []byte) (string, error) {
		return merged, os.WriteFile(merged, data, 0o600)
	})
	return out, err
}

// hookCommands is the commands of settings' hooks for event, each as
// matcher|type|timeout|command.
func hookCommands(t *testing.T, settings, event string) []string {
	t.Helper()
	var s struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
			Hooks   []struct {
				Type    string          `json:"type"`
				Timeout json.RawMessage `json:"timeout"`
				Command string          `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(settings), &s); err != nil {
		t.Fatalf("settings %s: %v", settings, err)
	}
	var cmds []string
	for _, g := range s.Hooks[event] {
		for _, h := range g.Hooks {
			cmds = append(cmds, g.Matcher+"|"+h.Type+"|"+string(h.Timeout)+"|"+h.Command)
		}
	}
	return cmds
}

// Without a --settings, one is added first: a UserPromptSubmit hook, and a
// PostToolUse hook on the edit tools only, each with a 5 s timeout.
func TestHeadsUpHooks(t *testing.T) {
	t.Parallel()
	args, err := withHooks([]string{"-p", "x"}, "/", "")
	if err != nil {
		t.Fatal(err)
	}
	if args[0] != SettingsOption || !slices.Equal(args[2:], []string{"-p", "x"}) {
		t.Fatalf("args %q", args)
	}
	if got, want := hookCommands(t, args[1], UserPromptSubmit), []string{"|command|5|run --event UserPromptSubmit"}; !slices.Equal(got, want) {
		t.Fatalf("UserPromptSubmit hooks %q, want %q", got, want)
	}
	if got, want := hookCommands(t, args[1], PostToolUse), []string{"^(Write|Edit|MultiEdit|NotebookEdit)$|command|5|run --event PostToolUse"}; !slices.Equal(got, want) {
		t.Fatalf("PostToolUse hooks %q, want %q", got, want)
	}
}

func TestHeadsUpMergesIntoTheOwnersSettings(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	own := `{"model":"haiku","env":{"SECRET":"s3cr3t"},"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"mine"}]}]}}`
	if err := os.WriteFile(filepath.Join(dir, ownSettings), []byte(own), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		args []string
		at   int // the settings value's index in the result
		cut  string
		file bool // passed as the merged file, not inline
	}{
		{"inline", []string{"-p", "x", SettingsOption, own}, 3, "", false},
		{"attached", []string{SettingsOption + "=" + own, "-p", "x"}, 0, SettingsOption + "=", false},
		{"file", []string{SettingsOption, ownSettings}, 1, "", true},
		{"attached file", []string{SettingsOption + "=" + ownSettings}, 0, SettingsOption + "=", true},
		{"absolute file", []string{SettingsOption, filepath.Join(dir, ownSettings)}, 1, "", true},
	} {
		merged := filepath.Join(t.TempDir(), "s.settings.json")
		got, err := withHooks(c.args, dir, merged)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(got) != len(c.args) {
			t.Fatalf("%s: args %q", c.name, got)
		}
		value := strings.TrimPrefix(got[c.at], c.cut)
		if c.file {
			// The owner's file is never copied onto the command line.
			if value != merged || strings.Contains(strings.Join(got, " "), "s3cr3t") {
				t.Fatalf("%s: args %q, want the merged file %s", c.name, got, merged)
			}
			data, err := os.ReadFile(merged)
			if err != nil {
				t.Fatal(err)
			}
			value = string(data)
		} else if _, err := os.Stat(merged); !os.IsNotExist(err) {
			t.Fatalf("%s: an inline --settings wrote %s", c.name, merged)
		}
		var s map[string]json.RawMessage
		if err := json.Unmarshal([]byte(value), &s); err != nil || string(s["model"]) != `"haiku"` {
			t.Fatalf("%s: settings %s lost the owner's (%v)", c.name, value, err)
		}
		if cmds := hookCommands(t, value, UserPromptSubmit); len(cmds) != 2 || cmds[0] != "|command||mine" {
			t.Fatalf("%s: UserPromptSubmit hooks %q, want the owner's then ours", c.name, cmds)
		}
	}
	// A large settings file is fine (it isn't copied); a large inline one
	// would break the command line: left as it is, with why.
	big := `{"model":"haiku","note":"` + strings.Repeat("x", maxInlineSettings) + `"}`
	if err := os.WriteFile(filepath.Join(dir, "big.json"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := withHooks([]string{SettingsOption, "big.json"}, dir, filepath.Join(t.TempDir(), "m.json")); err != nil {
		t.Fatalf("a large settings file: %v", err)
	}
	args := []string{SettingsOption, big}
	if got, err := withHooks(args, dir, filepath.Join(t.TempDir(), "m.json")); err == nil || !slices.Equal(got, args) {
		t.Fatalf("a large inline --settings: %v", err)
	}
}

func TestHeadsUpLeavesSettingsItCantMerge(t *testing.T) {
	t.Parallel()
	for name, args := range map[string][]string{
		"twice":       {SettingsOption, "{}", SettingsOption + "={}"},
		"no value":    {"-p", "x", SettingsOption},
		"empty":       {SettingsOption + "="},
		"not json":    {SettingsOption, "{not json"},
		"no file":     {SettingsOption, "missing.json"},
		"a folder":    {SettingsOption, "."},
		"array":       {SettingsOption, "[]"},
		jsonNull:      {SettingsOption, jsonNull},
		"bad hooks":   {SettingsOption, `{"hooks":[]}`},
		"hook object": {SettingsOption, `{"hooks":{"Stop":{}}}`},
	} {
		got, err := withHooks(args, t.TempDir(), filepath.Join(t.TempDir(), "m.json"))
		if err == nil || !slices.Equal(got, args) {
			t.Errorf("%s: %q, %v; want the arguments unchanged and why", name, got, err)
		}
	}
	// A merged file that can't be written: unchanged, with why.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ownSettings), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{SettingsOption, ownSettings}
	got, _, err := WithHooks(args, settingsAt(args), dir, testHooks(), func([]byte) (string, error) { return "", os.ErrPermission })
	if err == nil || !strings.Contains(err.Error(), "write the merged --settings") || !slices.Equal(got, args) {
		t.Fatalf("%q, %v", got, err)
	}
}

// claude's subcommands and aliases (2.1.322) run no session; a prompt is
// none.
func TestSubcommand(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"mcp", "doctor", "update", "upgrade", "agents", "attach", "plugins", "config", "migrate-installer"} {
		if !Subcommand(s) {
			t.Errorf("%s is no subcommand", s)
		}
	}
	for _, s := range []string{"", "update the readme", "-p", "fix the bug"} {
		if Subcommand(s) {
			t.Errorf("%q is a subcommand", s)
		}
	}
}

// A hook's answer is Claude's hookSpecificOutput with the text as
// additionalContext.
func TestWriteHookContext(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	if err := WriteHookContext(&b, PostToolUse, `FYI "a.go"`); err != nil {
		t.Fatal(err)
	}
	if want := `{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"FYI \"a.go\""}}` + "\n"; b.String() != want {
		t.Fatalf("answer %s, want %s", b.String(), want)
	}
}

// A hook's input names its conversation (session_id) and, inside a
// subagent only, the subagent (agent_id): the main agent of claude --agent
// has an agent_type but no agent_id (Claude Code 2.1.322).
func TestParseHookInput(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		input, session string
		sub, err       bool
	}{
		{`{"session_id":"s1","tool_name":"Write"}`, "s1", false, false},
		{`{"session_id":"s1","agent_type":"reviewer"}`, "s1", false, false},
		{`{"session_id":"s1","agent_id":"a1","agent_type":"Explore"}`, "s1", true, false},
		{`{"agent_id":null,"session_id":null}`, "", false, false},
		{`{"agent_id":""}`, "", false, false},
		{``, "", false, true},
		{`null`, "", false, true},
		{`[]`, "", false, true},
		{`{"agent_id":7}`, "", false, true},
		{`{"session_id":7}`, "", false, true},
	} {
		in, err := ParseHookInput([]byte(c.input))
		if in.SessionID != c.session || in.InSubagent() != c.sub || (err != nil) != c.err {
			t.Errorf("ParseHookInput(%s) = %+v, %v", c.input, in, err)
		}
	}
}

// The owner's --settings that disable all hooks are merged into, and said.
func TestWithHooksSaysTheOwnersSettingsDisableHooks(t *testing.T) {
	t.Parallel()
	for value, want := range map[string]bool{
		`{"disableAllHooks":true}`:  true,
		`{"disableAllHooks":"yes"}`: false,
		`{"model":"haiku"}`:         false,
	} {
		args := []string{SettingsOption, value}
		_, off, err := WithHooks(args, settingsAt(args), "/", testHooks(), nil)
		if err != nil || off != want {
			t.Errorf("%s: off %v, %v; want %v", value, off, err, want)
		}
	}
	if _, off, _ := WithHooks(nil, nil, "/", testHooks(), nil); off { //nolint:errcheck // only the flag
		t.Error("no --settings: off")
	}
}
