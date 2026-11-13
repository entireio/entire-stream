package streamcmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/entireio/entire-stream/internal/claude"
)

const (
	// ownSettings is the owner's --settings file in the tests.
	ownSettings = "s.json"
	// agentOption is claude's --agent.
	agentOption = "--agent"
	// claudeMCP is claude's mcp subcommand.
	claudeMCP = "mcp"
)

// testHooks is the heads-up hooks of a program at a path with a space and a
// quote.
func testHooks() map[string][]any {
	return headsUpHooks("/opt/my bin/it's/entire-stream", "/tmp/s.sock", "s'1")
}

// hookCommands is the commands of settings' hooks for event.
func hookCommands(t *testing.T, settings, event string) []string {
	t.Helper()
	var s struct {
		Hooks map[string][]struct {
			Hooks []struct {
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
			cmds = append(cmds, h.Command)
		}
	}
	return cmds
}

func TestHeadsUpHooksQuoteTheirArguments(t *testing.T) {
	t.Parallel()
	args, _, err := withHeadsUp([]string{"-p", "x"}, "/", testHooks(), "")
	if err != nil {
		t.Fatal(err)
	}
	if args[0] != claude.SettingsOption || !slices.Equal(args[2:], []string{"-p", "x"}) {
		t.Fatalf("args %q", args)
	}
	for _, event := range []string{claude.UserPromptSubmit, claude.PostToolUse} {
		want := `'/opt/my bin/it'\''s/entire-stream' heads-up --socket '/tmp/s.sock' --session 's'\''1' --event ` + event
		if got := hookCommands(t, args[1], event); !slices.Equal(got, []string{want}) {
			t.Fatalf("%s hooks %q, want %q", event, got, want)
		}
	}
}

// The owner's --settings that disable all hooks are said.
func TestHeadsUpSaysTheOwnersSettingsDisableHooks(t *testing.T) {
	t.Parallel()
	_, off, err := withHeadsUp([]string{claude.SettingsOption, `{"disableAllHooks":true}`}, "/", testHooks(), "")
	if err != nil || !off {
		t.Fatalf("off %v, %v", off, err)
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
	if _, _, err := withHeadsUp([]string{claude.SettingsOption, ownSettings}, dir, testHooks(), merged); err != nil {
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
	if _, _, err := withHeadsUp([]string{claude.SettingsOption, ownSettings}, dir, testHooks(), link); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("written through a link: %v", err)
	}
}

// The --settings merged into are the ones claude's option scan finds, and
// a claude subcommand gets no hooks.
func TestHeadsUpFindsTheSettingsAndSubcommands(t *testing.T) {
	t.Parallel()
	// Given twice, either form: left as it is, with why.
	args := []string{claude.SettingsOption, "{}", "-p", "x", claude.SettingsOption + "={}"}
	if got, _, err := withHeadsUp(args, "/", testHooks(), ""); err == nil || !slices.Equal(got, args) {
		t.Errorf("%q: %q, %v; want the arguments unchanged and why", args, got, err)
	}
	// A claude subcommand runs no session: no hooks.
	for _, args := range [][]string{{claudeMCP, "get", "x"}, {"--verbose", "doctor"}, {"update"}, {"agents"}, {"attach", "x"}, {"plugins", listCmd}} {
		if got, _, err := withHeadsUp(args, "/", testHooks(), ""); err == nil || !slices.Equal(got, args) {
			t.Errorf("%q: %q, %v; want the arguments unchanged and why", args, got, err)
		}
	}
	// A prompt is no subcommand, nor is an option's value.
	for _, args := range [][]string{{"-p", "update the readme"}, {agentOption, claudeMCP}, {"--debug", "doctor"}} {
		if got, _, err := withHeadsUp(args, "/", testHooks(), ""); err != nil || got[0] != claude.SettingsOption {
			t.Errorf("%q: %q, %v; want the hooks", args, got, err)
		}
	}
	// Another option's value that reads like --settings is no --settings.
	got, _, err := withHeadsUp([]string{"--system-prompt", claude.SettingsOption}, "/", testHooks(), "")
	if err != nil || got[0] != claude.SettingsOption {
		t.Fatalf("%q, %v", got, err)
	}
}
