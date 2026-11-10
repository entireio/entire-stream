package streamcmd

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

// testHooks is the heads-up hooks of a program at a path with a space and a
// quote.
func testHooks() map[string][]any {
	return headsUpHooks("/opt/my bin/it's/entire-stream", "/tmp/s.sock")
}

// hookCommands is the commands of settings' hooks for event.
func hookCommands(t *testing.T, settings, event string) []string {
	t.Helper()
	var s struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
			Hooks   []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(settings), &s); err != nil {
		t.Fatalf("settings %s: %v", settings, err)
	}
	var cmds []string
	for _, g := range s.Hooks[event] {
		for _, h := range g.Hooks {
			cmds = append(cmds, g.Matcher+"|"+h.Type+"|"+h.Command)
		}
	}
	return cmds
}

func TestHeadsUpHooksQuoteTheirArguments(t *testing.T) {
	t.Parallel()
	args, err := withHeadsUp([]string{"-p", "x"}, "/", testHooks(), "")
	if err != nil {
		t.Fatal(err)
	}
	if args[0] != settingsOption || !slices.Equal(args[2:], []string{"-p", "x"}) {
		t.Fatalf("args %q", args)
	}
	want := `|command|'/opt/my bin/it'\''s/entire-stream' heads-up --socket '/tmp/s.sock' --event UserPromptSubmit`
	if got := hookCommands(t, args[1], hookUserPromptSubmit); !slices.Equal(got, []string{want}) {
		t.Fatalf("UserPromptSubmit hooks %q, want %q", got, want)
	}
	if got := hookCommands(t, args[1], hookPostToolUse); len(got) != 1 || !strings.HasPrefix(got[0], editMatcher+"|command|") {
		t.Fatalf("PostToolUse hooks %q", got)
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
		{"inline", []string{"-p", "x", settingsOption, own}, 3, "", false},
		{"attached", []string{settingsOption + "=" + own, "-p", "x"}, 0, settingsOption + "=", false},
		{"file", []string{settingsOption, ownSettings}, 1, "", true},
		{"attached file", []string{settingsOption + "=" + ownSettings}, 0, settingsOption + "=", true},
		{"absolute file", []string{settingsOption, filepath.Join(dir, ownSettings)}, 1, "", true},
	} {
		merged := filepath.Join(t.TempDir(), "s.settings.json")
		got, err := withHeadsUp(c.args, dir, testHooks(), merged)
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
			info, err := os.Stat(merged)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("%s: the merged file: %v, %v", c.name, info, err)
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
		if cmds := hookCommands(t, value, hookUserPromptSubmit); len(cmds) != 2 || cmds[0] != "|command|mine" {
			t.Fatalf("%s: UserPromptSubmit hooks %q, want the owner's then ours", c.name, cmds)
		}
	}
	// A large settings file is fine (it isn't copied); a large inline one
	// would break the command line: left as it is, with why.
	big := `{"model":"haiku","note":"` + strings.Repeat("x", maxInlineSettings) + `"}`
	if err := os.WriteFile(filepath.Join(dir, "big.json"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := withHeadsUp([]string{settingsOption, "big.json"}, dir, testHooks(), filepath.Join(t.TempDir(), "m.json")); err != nil {
		t.Fatalf("a large settings file: %v", err)
	}
	args := []string{settingsOption, big}
	if got, err := withHeadsUp(args, dir, testHooks(), filepath.Join(t.TempDir(), "m.json")); err == nil || !slices.Equal(got, args) {
		t.Fatalf("a large inline --settings: %v", err)
	}
}

// The merged file replaces what a crashed run left (with its own mode),
// and is never written through a link.
func TestHeadsUpMergedFileIsNew(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ownSettings), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	merged := filepath.Join(t.TempDir(), "s.settings.json")
	if err := os.WriteFile(merged, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := withHeadsUp([]string{settingsOption, ownSettings}, dir, testHooks(), merged); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(merged); err != nil || info.Mode() != 0o600 {
		t.Fatalf("the merged file: %v, %v", info, err)
	}
	target := filepath.Join(t.TempDir(), "target")
	link := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := withHeadsUp([]string{settingsOption, ownSettings}, dir, testHooks(), link); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("written through a link: %v", err)
	}
}

func TestHeadsUpLeavesSettingsItCantMerge(t *testing.T) {
	t.Parallel()
	for name, args := range map[string][]string{
		"twice":       {settingsOption, "{}", settingsOption + "={}"},
		"no value":    {"-p", "x", settingsOption},
		"empty":       {settingsOption + "="},
		"not json":    {settingsOption, "{not json"},
		"no file":     {settingsOption, "missing.json"},
		"a folder":    {settingsOption, "."},
		"array":       {settingsOption, "[]"},
		"null":        {settingsOption, "null"},
		"bad hooks":   {settingsOption, `{"hooks":[]}`},
		"hook object": {settingsOption, `{"hooks":{"Stop":{}}}`},
	} {
		got, err := withHeadsUp(args, t.TempDir(), testHooks(), filepath.Join(t.TempDir(), "m.json"))
		if err == nil || !slices.Equal(got, args) {
			t.Errorf("%s: %q, %v; want the arguments unchanged and why", name, got, err)
		}
	}
	// A claude subcommand runs no session: no hooks.
	for _, args := range [][]string{{mcpCmd, "get", "x"}, {"--verbose", "doctor"}, {"update"}, {"agents"}, {"attach", "x"}, {"plugins", listCmd}} {
		if got, err := withHeadsUp(args, "/", testHooks(), ""); err == nil || !slices.Equal(got, args) {
			t.Errorf("%q: %q, %v; want the arguments unchanged and why", args, got, err)
		}
	}
	// A prompt is no subcommand, nor is an option's value.
	for _, args := range [][]string{{"-p", "update the readme"}, {"--agent", mcpCmd}, {"--debug", "doctor"}} {
		if got, err := withHeadsUp(args, "/", testHooks(), ""); err != nil || got[0] != settingsOption {
			t.Errorf("%q: %q, %v; want the hooks", args, got, err)
		}
	}
	// Another option's value that reads like --settings is no --settings.
	got, err := withHeadsUp([]string{"--system-prompt", settingsOption}, "/", testHooks(), "")
	if err != nil || got[0] != settingsOption {
		t.Fatalf("%q, %v", got, err)
	}
}
