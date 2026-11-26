package agentguide

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// Values the tests share.
const (
	emptyJSON   = "{}\n"
	bashMatcher = "Bash"
)

var allHooks = Options{Claude: true, Codex: true, OpenCode: true}

// preToolUse is the PreToolUse groups of a hook file.
func preToolUse(t *testing.T, data string) []hookGroup {
	t.Helper()
	return eventGroups(t, data, PreToolUse)
}

// eventGroups is an event's groups in a hook file.
func eventGroups(t *testing.T, data, event string) []hookGroup {
	t.Helper()
	var f struct {
		Hooks map[string][]hookGroup `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(data), &f); err != nil {
		t.Fatalf("%v: %s", err, data)
	}
	return f.Hooks[event]
}

// The hooks and the plugin are written only when asked for, each agent's
// own; a second run changes nothing; Remove, with or without the flags,
// deletes the files and folders that hold nothing else.
func TestInstallHooksOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	if _, err := Install(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{".claude", dotCodexDir, ".opencode"} {
		if !missing(t, repo, d) {
			t.Fatalf("Install without the flags created %s", d)
		}
	}
	changes, err := Install(repo, Options{Codex: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := changed(changes); got != "created "+CodexHooksFile+"; created "+HookRecordFile || !missing(t, repo, ".claude") {
		t.Errorf("--codex: %q", got)
	}
	changes, err = Install(repo, allHooks)
	if err != nil {
		t.Fatal(err)
	}
	if got := changed(changes); !strings.Contains(got, "created "+ClaudeSettingsFile) || !strings.Contains(got, "created "+OpenCodePluginFile) || strings.Contains(got, CodexHooksFile) {
		t.Errorf("all: %q", got)
	}
	for file, h := range map[string]hookFile{ClaudeSettingsFile: claudeHooks, CodexHooksFile: codexHooks} {
		data := read(t, repo, file)
		for _, event := range h.events {
			g := eventGroups(t, data, event)
			if len(g) != 1 || g[0].Matcher != h.matcher || len(g[0].Hooks) != 1 || g[0].Hooks[0].Command != CheckEditCommand(h.agent) || g[0].Hooks[0].Timeout != hookTimeout {
				t.Errorf("%s %s: %+v", file, event, g)
			}
		}
	}
	if data := read(t, repo, ClaudeSettingsFile); !strings.Contains(data, `"command": "entire stream check-edit --agent claude --entrypoint \"${CLAUDE_CODE_ENTRYPOINT:-}\" --parent-codex \"${CODEX_THREAD_ID:-}\" 2>/dev/null || true"`) {
		t.Errorf("the command isn't written as it is: %s", data)
	}
	if read(t, repo, OpenCodePluginFile) != OpenCodePlugin {
		t.Error("the plugin isn't OpenCodePlugin")
	}
	if changes, err := Install(repo, allHooks); err != nil || len(changes) != 0 {
		t.Errorf("second Install = %q, %v", changed(changes), err)
	}
	changes, err = Remove(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{".claude", dotCodexDir, ".opencode", HookRecordFile} {
		if !missing(t, repo, d) {
			t.Errorf("Remove left %s (%q)", d, changed(changes))
		}
	}
}

// The user's settings: init-agents' group goes at the end of PreToolUse,
// everything else stays byte for byte, and Remove gives the file back
// exactly, whatever its indentation or final newline.
func TestHooksRoundTripTheUsersSettings(t *testing.T) {
	t.Parallel()
	for name, settings := range map[string]string{
		"two spaces": `{
  "permissions": {
    "allow": ["Bash(go test:*)"],
    "deny": []
  },
  "hooks": {
    "PostToolUse": [
      {"matcher": "Write", "hooks": [{"type": "command", "command": "gofmt -w"}]}
    ],
    "PreToolUse": [
      {
        "matcher": "Bash",
        "hooks": [
          {
            "type": "command",
            "command": "./check-bash.sh"
          }
        ]
      }
    ]
  },
  "model": "opus"
}
`,
		"four spaces, no final newline": "{\n    \"model\": \"opus\",\n    \"env\": {\n        \"A\": \"\\u00e9<\"\n    }\n}",
		"tabs, no hooks key":            "{\n\t\"z\": 1,\n\t\"a\": [1, 2]\n}\n",
		"empty object":                  emptyJSON,
		"empty hooks, CRLF":             "{\r\n  \"hooks\": {},\r\n  \"model\": \"opus\"\r\n}\r\n",
		"empty PreToolUse":              "{\n  \"hooks\": {\n    \"PreToolUse\": [],\n    \"PostToolUse\": []\n  }\n}\n",
	} {
		for _, f := range []string{ClaudeSettingsFile, CodexHooksFile} {
			repo := t.TempDir()
			write(t, repo, f, settings)
			if _, err := Install(repo, allHooks); err != nil {
				t.Fatalf("%s %s: %v", name, f, err)
			}
			got := read(t, repo, f)
			groups := preToolUse(t, got)
			if last := groups[len(groups)-1]; !strings.Contains(last.Hooks[0].Command, checkEditPrefix) {
				t.Errorf("%s %s: init-agents' group isn't last: %s", name, f, got)
			}
			if name == "two spaces" && (len(groups) != 2 || groups[0].Matcher != bashMatcher || !strings.Contains(got, `"allow": ["Bash(go test:*)"]`)) {
				t.Errorf("%s %s: the user's entries changed: %s", name, f, got)
			}
			if _, err := Remove(repo, Options{}); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(settings, "\r\n") && strings.Contains(strings.ReplaceAll(got, "\r\n", ""), "\n") {
				t.Errorf("%s %s: mixed line endings after Install: %q", name, f, got)
			}
			if back := read(t, repo, f); back != settings {
				t.Errorf("%s %s: Remove gave back\n%s\nwant\n%s", name, f, back, settings)
			}
		}
	}
}

// A group of init-agents' own with other settings (its matcher, its
// timeout) is updated where it is (the user's groups after it keep their
// places), a second copy dropped; a group
// running check-edit beside the user's own hooks is the user's.
func TestHooksUpdateTheirOwnOlderGroup(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	old := `{"matcher": "apply_patch", "hooks": [{"type": "command", "command": "entire stream check-edit --agent codex", "timeout": 3}]}`
	mixed := `{"matcher": "Bash", "hooks": [{"type": "command", "command": "entire stream check-edit --agent codex"}, {"type": "command", "command": "./mine"}]}`
	write(t, repo, CodexHooksFile, `{
  "hooks": {
    "PreToolUse": [
      `+old+`,
      `+mixed+`,
      `+old+`
    ]
  }
}
`)
	changes, err := Install(repo, Options{Codex: true})
	if err != nil || !strings.Contains(changed(changes), "updated "+CodexHooksFile) {
		t.Fatalf("%q %v", changed(changes), err)
	}
	g := preToolUse(t, read(t, repo, CodexHooksFile))
	if len(g) != 2 || g[0].Matcher != codexHooks.matcher || g[0].Hooks[0].Timeout != hookTimeout || g[1].Matcher != bashMatcher {
		t.Errorf("%+v", g)
	}
	if _, err := Remove(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if g := preToolUse(t, read(t, repo, CodexHooksFile)); len(g) != 1 || g[0].Matcher != bashMatcher {
		t.Errorf("Remove left %+v", g)
	}
}

// What init-agents can't read or mustn't write through is refused before
// anything is written: comments, a "hooks" of another type, a key twice,
// links and hard links. Remove leaves such files alone.
func TestHooksRefuse(t *testing.T) {
	t.Parallel()
	for name, setup := range map[string]func(t *testing.T, repo string){
		"comments":          func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, "{\n  // mine\n  \"a\": 1\n}\n") },
		"trailing comma":    func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, "{\"a\": 1,}\n") },
		"hooks not object":  func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, `{"hooks": []}`) },
		"PreToolUse object": func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, `{"hooks": {"PreToolUse": {}}}`) },
		"key twice":         func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, `{"hooks": {}, "hooks": {}}`) },
		"not an object":     func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, `[]`) },
		"two values":        func(t *testing.T, repo string) { write(t, repo, ClaudeSettingsFile, `{} {}`) },
		"linked file": func(t *testing.T, repo string) {
			write(t, repo, "elsewhere.json", emptyJSON)
			symlink(t, "../elsewhere.json", filepath.Join(repo, ClaudeSettingsFile))
		},
		"linked folder": func(t *testing.T, repo string) {
			outside := t.TempDir()
			write(t, outside, "settings.json", emptyJSON)
			symlink(t, outside, filepath.Join(repo, ".claude"))
		},
		"hard link": func(t *testing.T, repo string) {
			if runtime.GOOS == "windows" {
				t.Skip("link counts")
			}
			outside := t.TempDir()
			write(t, outside, "s.json", emptyJSON)
			write(t, repo, ".claude/x", "")
			if err := os.Link(filepath.Join(outside, "s.json"), filepath.Join(repo, ClaudeSettingsFile)); err != nil {
				t.Skip(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repo := t.TempDir()
			setup(t, repo)
			before := snapshot(t, repo)
			if changes, err := Install(repo, Options{Claude: true}); err == nil {
				t.Fatalf("Install = %q, want a refusal", changed(changes))
			}
			if after := snapshot(t, repo); after != before {
				t.Errorf("a refused Install wrote:\n%s\nwas\n%s", after, before)
			}
			if _, err := Remove(repo, Options{}); err != nil {
				t.Errorf("Remove: %v", err)
			}
			if after := snapshot(t, repo); after != before {
				t.Errorf("Remove changed what isn't init-agents':\n%s", after)
			}
		})
	}
}

// The OpenCode plugin: an older one of init-agents' own is updated, someone
// else's refused; Remove keeps OpenCode's own files in .opencode (its
// package.json, node_modules) and the folders holding them.
func TestOpenCodePlugin(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, OpenCodePluginFile, "export default {}\n")
	if _, err := Install(repo, Options{OpenCode: true}); err == nil || !strings.Contains(err.Error(), "not entire stream's") {
		t.Errorf("someone else's plugin: %v", err)
	}
	write(t, repo, OpenCodePluginFile, ocFile.marker+"; older\nexport default {}\n")
	write(t, repo, ".opencode/package.json", emptyJSON)
	write(t, repo, ".opencode/node_modules/x/index.js", "")
	changes, err := Install(repo, Options{OpenCode: true})
	if err != nil || !strings.Contains(changed(changes), "updated "+OpenCodePluginFile) || read(t, repo, OpenCodePluginFile) != OpenCodePlugin {
		t.Fatalf("%q %v", changed(changes), err)
	}
	if _, err := Remove(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if !missing(t, repo, OpenCodePluginFile) || !missing(t, repo, ".opencode/plugins") || read(t, repo, ".opencode/package.json") != emptyJSON {
		t.Error("Remove didn't delete just the plugin and its empty folder")
	}
}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skip(err)
	}
}

// Codex trusts a hook by its place: when init-agents' group goes (remove)
// or a copy of it is dropped, the user's groups after it moved up, and
// init-agents says which so the user reviews them in /hooks. Groups before
// it, and Claude Code's, are not named.
func TestHooksNoteCodexGroupsThatMoved(t *testing.T) {
	t.Parallel()
	mine := func(m string) string {
		return `{"matcher": "` + m + `", "hooks": [{"type": "command", "command": "./` + m + `.sh"}]}`
	}
	repo := t.TempDir()
	write(t, repo, CodexHooksFile, `{"hooks": {"PreToolUse": [`+mine("before")+`]}}`)
	changes, err := Install(repo, Options{Codex: true})
	if err != nil || noted(changes) != "" {
		t.Fatalf("%q %v", noted(changes), err)
	}
	// The user adds a group after init-agents'.
	data := strings.Replace(read(t, repo, CodexHooksFile), "\n    ]", ",\n      "+mine("after")+"\n    ]", 1)
	write(t, repo, CodexHooksFile, data)
	if g := preToolUse(t, data); len(g) != 3 || g[2].Matcher != "after" {
		t.Fatalf("%s", data)
	}
	changes, err = Remove(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if n := noted(changes); !strings.Contains(n, "review these hooks again in /hooks") || !strings.Contains(n, `"after"`) || strings.Contains(n, `"before"`) {
		t.Errorf("note %q", n)
	}

	// A second copy of init-agents' group, dropped on install.
	repo = t.TempDir()
	ourGroup := `{"matcher": "apply_patch", "hooks": [{"type": "command", "command": "entire stream check-edit --agent codex"}]}`
	write(t, repo, CodexHooksFile, `{"hooks": {"PreToolUse": [`+ourGroup+`, `+ourGroup+`, `+mine("after")+`]}}`)
	changes, err = Install(repo, Options{Codex: true})
	if n := noted(changes); err != nil || !strings.Contains(n, `"after"`) {
		t.Errorf("dedupe: %q %v", n, err)
	}

	// Claude Code doesn't trust by place: no note.
	repo = t.TempDir()
	write(t, repo, ClaudeSettingsFile, `{"hooks": {"PreToolUse": [`+ourGroup+`, `+mine("after")+`]}}`)
	if changes, err := Remove(repo, Options{}); err != nil || noted(changes) != "" {
		t.Errorf("Claude: %q %v", noted(changes), err)
	}
}

func noted(changes []Change) string {
	var n []string
	for _, c := range changes {
		if c.Note != "" {
			n = append(n, c.Note)
		}
	}
	return strings.Join(n, "\n")
}

// What init-agents created is recorded, so --remove keeps what the user
// had; without the record (deleted, or a link) nothing it can't tell is
// deleted: the containers stay, empty.
func TestHooksRecord(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	if _, err := Install(repo, Options{Claude: true}); err != nil {
		t.Fatal(err)
	}
	if rec := read(t, repo, HookRecordFile); !strings.Contains(rec, `"file"`) || !strings.Contains(rec, `"hooks.PostToolUse"`) {
		t.Errorf("record %s", rec)
	}
	if err := os.Remove(filepath.Join(repo, HookRecordFile)); err != nil {
		t.Fatal(err)
	}
	if _, err := Remove(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, ClaudeSettingsFile); got != "{\n  \"hooks\": {\n    \"PreToolUse\": [],\n    \"PostToolUse\": []\n  }\n}\n" {
		t.Errorf("without the record: %q", got)
	}

	repo = t.TempDir()
	write(t, repo, "elsewhere.json", emptyJSON)
	symlink(t, "../elsewhere.json", filepath.Join(repo, HookRecordFile))
	if _, err := Install(repo, Options{Claude: true}); err == nil {
		t.Error("a linked record was taken")
	}
}

// Claude Code's hook command gives check-edit CLAUDE_CODE_ENTRYPOINT as an
// argument: entire runs plugins with a filtered environment (like the fake
// entire here: only PATH, HOME and ENTIRE_*), so the variable itself never
// reaches check-edit. The hook's shell expands it; unset, it is "".
func TestClaudeHookCommandPassesTheEntrypoint(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "the hook runs through sh")
	dir := t.TempDir()
	args := filepath.Join(dir, "args")
	write(t, dir, "bin/entire", "#!/bin/sh\nexec env -i PATH=\"$PATH\" /bin/sh -c 'printf \"%s|\" \"$@\" > \""+args+"\"; printf \"env=%s\" \"${CLAUDE_CODE_ENTRYPOINT-unset}\" >> \""+args+"\"' sh \"$@\"\n")
	if err := os.Chmod(filepath.Join(dir, "bin", "entire"), 0o755); err != nil {
		t.Fatal(err)
	}
	for entrypoint, want := range map[string]string{"cli": "stream|check-edit|--agent|claude|--entrypoint|cli|--parent-codex|thread-1|env=unset", "": "stream|check-edit|--agent|claude|--entrypoint||--parent-codex|thread-1|env=unset"} {
		cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", CheckEditCommand(Claude))
		cmd.Env = []string{"PATH=" + filepath.Join(dir, "bin") + ":/usr/bin:/bin", "CODEX_THREAD_ID=thread-1"}
		if entrypoint != "" {
			cmd.Env = append(cmd.Env, "CLAUDE_CODE_ENTRYPOINT="+entrypoint)
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		if got := read(t, dir, "args"); got != want {
			t.Errorf("CLAUDE_CODE_ENTRYPOINT=%q: entire got %q, want %q", entrypoint, got, want)
		}
	}
}

// Codex runs a hook's command with the user's $SHELL -lc: its command
// runs its own sh -c, so under fish, zsh or bash, with no entire on PATH,
// it exits 0 and prints nothing, and with one, its answer comes through.
// The case it exists for is fish's: there a missing command exits 127 past
// "|| true" (the bare command fails this test under fish). Each shell runs
// only where it is installed: fish is exercised on developers' machines;
// CI covers sh and bash, where the sh case asserts the same thing (no
// entire: exit 0, nothing printed).
func TestCodexHookCommandUnderAnyShell(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "POSIX shells")
	dir := t.TempDir()
	write(t, dir, "with/entire", "#!/bin/sh\nprintf '{\"answer\":1}'\n")
	if err := os.Chmod(filepath.Join(dir, "with", "entire"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, shell := range []string{"/bin/sh", bashName, "zsh", "fish"} {
		bin, err := exec.LookPath(shell)
		if err != nil {
			continue
		}
		for path, want := range map[string]string{"/usr/bin:/bin": "", filepath.Join(dir, "with") + ":/usr/bin:/bin": `{"answer":1}`} {
			cmd := exec.CommandContext(t.Context(), bin, "-c", CheckEditCommand(Codex))
			cmd.Env = []string{"PATH=" + path, "HOME=" + dir}
			out, err := cmd.Output()
			if err != nil || string(out) != want {
				t.Errorf("%s, PATH=%s: %q, %v; want %q and exit 0", shell, path, out, err, want)
			}
		}
	}
}

// A group of the user's whose command runs check-edit inside its own
// wrapper isn't init-agents': install adds its own group beside it, and
// --remove leaves it.
func TestHooksLeaveTheUsersWrapperAlone(t *testing.T) {
	t.Parallel()
	for _, f := range []string{ClaudeSettingsFile, CodexHooksFile} {
		repo := t.TempDir()
		wrapper := `{"matcher": "Edit", "hooks": [{"type": "command", "command": "./log.sh && entire stream check-edit --agent codex 2>/dev/null || true"}]}`
		write(t, repo, f, `{"hooks": {"PreToolUse": [`+wrapper+`]}}`+"\n")
		if _, err := Install(repo, allHooks); err != nil {
			t.Fatal(err)
		}
		if g := preToolUse(t, read(t, repo, f)); len(g) != 2 || !strings.HasPrefix(g[0].Hooks[0].Command, "./log.sh") {
			t.Errorf("%s: install changed the user's wrapper: %+v", f, g)
		}
		if _, err := Remove(repo, Options{}); err != nil {
			t.Fatal(err)
		}
		if g := preToolUse(t, read(t, repo, f)); len(g) != 1 || !strings.HasPrefix(g[0].Hooks[0].Command, "./log.sh") {
			t.Errorf("%s: --remove took the user's wrapper: %+v", f, g)
		}
	}
}

// With CodexRoot (the folder whose hooks file Codex reads in a linked
// worktree), Codex's hook goes there too, merged with the user's hooks and
// recorded in that folder's own record beside its other entries; Remove
// takes out only that, and a refusal there leaves both folders as they were.
func TestHooksInTheFileCodexReads(t *testing.T) {
	t.Parallel()
	repo, primary := t.TempDir(), t.TempDir()
	// The user's group is after a tool: the PreToolUse list is init-agents'
	// to create (and record), and to take out again.
	user := `{"hooks": {"PostToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "mine"}]}]}}` + "\n"
	write(t, primary, CodexHooksFile, user)
	claudeRec := `{"about": "x", "created": {".claude/settings.json": ["file"]}}` + "\n"
	write(t, primary, HookRecordFile, claudeRec)
	opts := Options{Codex: true, CodexRoot: primary}
	changes, err := Install(repo, opts)
	if err != nil {
		t.Fatal(err)
	}
	want := "updated " + filepath.Join(primary, CodexHooksFile)
	if s := summary(changes); !strings.Contains(s, "created "+CodexHooksFile) || !strings.Contains(s, want) {
		t.Errorf("changes %s, want the worktree's file created and %q", s, want)
	}
	if n := noted(changes); !strings.Contains(n, primary) || !strings.Contains(n, "uncommitted change") {
		t.Errorf("notes %q don't say the file is another checkout's", n)
	}
	for _, dir := range []string{repo, primary} {
		if g := preToolUse(t, read(t, dir, CodexHooksFile)); len(g) == 0 || !ourCommand(g[len(g)-1].Hooks[0].Command) {
			t.Errorf("%s: no check-edit hook last: %+v", dir, g)
		}
	}
	if g := eventGroups(t, read(t, primary, CodexHooksFile), PostToolUse); g[0].Hooks[0].Command != usersCommand {
		t.Errorf("the user's hook moved: %+v", g)
	}
	rec := read(t, primary, HookRecordFile)
	if !strings.Contains(rec, ".claude/settings.json") || !strings.Contains(rec, `"hooks.PreToolUse"`) {
		t.Errorf("primary's record %s", rec)
	}
	if changes, err := Install(repo, opts); err != nil || len(changes) != 0 {
		t.Errorf("second install changed %s (%v)", summary(changes), err)
	}

	if _, err := Remove(repo, Options{CodexRoot: primary}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, primary, CodexHooksFile); eventGroups(t, got, PostToolUse)[0].Hooks[0].Command != usersCommand || strings.Contains(got, checkEditPrefix) || strings.Contains(got, PreToolUse) {
		t.Errorf("after Remove the primary's file is %q", got)
	}
	if got := read(t, primary, HookRecordFile); strings.Contains(got, CodexHooksFile) || !strings.Contains(got, ".claude/settings.json") {
		t.Errorf("after Remove the primary's record is %q", got)
	}
	if !missing(t, repo, dotCodexDir) || !missing(t, repo, HookRecordFile) {
		t.Error("the worktree's own hook file or record is left")
	}

	// A malformed file there, or a linked .codex: nothing is written in
	// either folder.
	for _, setup := range []func(dir string){
		func(dir string) { write(t, dir, CodexHooksFile, "{,}") },
		func(dir string) {
			elsewhere := t.TempDir()
			symlink(t, elsewhere, filepath.Join(dir, dotCodexDir))
		},
	} {
		repo, primary := t.TempDir(), t.TempDir()
		setup(primary)
		if _, err := Install(repo, Options{Codex: true, CodexRoot: primary}); err == nil || !strings.Contains(err.Error(), primary) {
			t.Errorf("install into a refused file: %v", err)
		}
		if entries, err := os.ReadDir(repo); err != nil || len(entries) != 0 {
			t.Errorf("a refusal wrote %v in the worktree (%v)", entries, err)
		}
		if !missing(t, primary, HookRecordFile) {
			t.Error("a refusal wrote the primary's record")
		}
	}
}

func summary(changes []Change) string {
	var s []string
	for _, c := range changes {
		s = append(s, c.What+" "+c.Path)
	}
	return strings.Join(s, "\n")
}

// Codex's group carries a Windows command (commandWindows) with nothing a
// shell reads, so cmd.exe and PowerShell run it as POSIX shells run the
// wrapped one; Claude Code's (Git Bash on Windows) has none. An older
// group without it is updated where it is.
func TestCodexHookWindowsCommand(t *testing.T) {
	t.Parallel()
	win := CheckEditCommandWindows(Codex)
	if strings.ContainsAny(win, `'"|&<>^%$;()`) || win != "entire stream check-edit --agent codex" {
		t.Errorf("the Windows command %q holds what a shell reads", win)
	}
	if CheckEditCommandWindows(Claude) != "" {
		t.Error("Claude Code got a Windows command")
	}
	repo := t.TempDir()
	older := `{"matcher": "apply_patch|Edit|Write|Bash", "hooks": [{"type": "command", "command": "` + strings.ReplaceAll(CheckEditCommand(Codex), `"`, `\"`) + `", "timeout": 10}]}`
	write(t, repo, CodexHooksFile, `{"hooks": {"PreToolUse": [`+older+`, {"matcher": "x", "hooks": [{"type": "command", "command": "mine"}]}]}}`+"\n")
	if _, err := Install(repo, Options{Codex: true, Claude: true}); err != nil {
		t.Fatal(err)
	}
	g := preToolUse(t, read(t, repo, CodexHooksFile))
	if len(g) != 2 || g[0].Hooks[0].CommandWindows != win || g[1].Hooks[0].Command != usersCommand {
		t.Errorf("Codex's groups: %+v", g)
	}
	if c := preToolUse(t, read(t, repo, ClaudeSettingsFile)); len(c) != 1 || c[0].Hooks[0].CommandWindows != "" {
		t.Errorf("Claude Code's group: %+v", c)
	}
	if strings.Contains(read(t, repo, ClaudeSettingsFile), "commandWindows") {
		t.Error("Claude Code's settings name commandWindows")
	}
}

// Rewriting a hook file keeps its mode: settings the user made private (or
// group-writable) stay so.
func TestHooksKeepTheFilesMode(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "POSIX modes")
	repo := t.TempDir()
	write(t, repo, ClaudeSettingsFile, emptyJSON)
	write(t, repo, CodexHooksFile, emptyJSON)
	for f, mode := range map[string]os.FileMode{ClaudeSettingsFile: 0o600, CodexHooksFile: 0o664} {
		if err := os.Chmod(filepath.Join(repo, f), mode); err != nil {
			t.Fatal(err)
		}
	}
	for _, apply := range []func(string, Options) ([]Change, error){Install, Remove} {
		if _, err := apply(repo, Options{Claude: true, Codex: true}); err != nil {
			t.Fatal(err)
		}
		for f, mode := range map[string]os.FileMode{ClaudeSettingsFile: 0o600, CodexHooksFile: 0o664} {
			info, err := os.Stat(filepath.Join(repo, f))
			if err != nil || info.Mode().Perm() != mode {
				t.Errorf("%s: mode %v (%v), want %v", f, info.Mode().Perm(), err, mode)
			}
		}
	}
}

// A file at the record's path that isn't init-agents' record is refused
// by install and left alone by --remove.
func TestRemoveLeavesSomeoneElsesRecord(t *testing.T) {
	t.Parallel()
	for _, data := range []string{"not json\n", `{"mine": true}` + "\n"} {
		repo := t.TempDir()
		write(t, repo, HookRecordFile, data)
		if _, err := Install(repo, Options{Claude: true}); err == nil {
			t.Errorf("%q: install took it", data)
		}
		if _, err := Remove(repo, Options{}); err != nil {
			t.Fatal(err)
		}
		if got := read(t, repo, HookRecordFile); got != data {
			t.Errorf("%q: --remove left %q", data, got)
		}
	}
}

// usersCommand is a user's own hook command in the tests' files.
const usersCommand = "mine"

// --remove with a hook file that became a link or a hard-linked file says
// it left it, and keeps its record entry, so a run once it is a plain file
// again finishes.
func TestRemoveSaysItLeftALinkedHookFile(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "links")
	for name, relink := range map[string]func(path string) error{
		"symlink": func(p string) error {
			target := p + ".real"
			if err := os.Rename(p, target); err != nil {
				return err
			}
			return os.Symlink(filepath.Base(target), p)
		},
		"hard link": func(p string) error { return os.Link(p, p+".other") },
	} {
		repo := t.TempDir()
		if _, err := Install(repo, Options{Codex: true}); err != nil {
			t.Fatal(err)
		}
		if err := relink(filepath.Join(repo, CodexHooksFile)); err != nil {
			t.Fatal(err)
		}
		changes, err := Remove(repo, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if s := summary(changes); !strings.Contains(s, LeftHook+" "+CodexHooksFile) {
			t.Errorf("%s: changes %q", name, s)
		}
		if rec := read(t, repo, HookRecordFile); !strings.Contains(rec, CodexHooksFile) {
			t.Errorf("%s: the record entry went: %q", name, rec)
		}
	}
}

// Options.Guard is asked about every file a run writes or deletes, all of
// them before anything is written or any folder made: one refusal leaves
// the repository as it was. On remove too.
func TestTheGuardIsAskedBeforeEveryWrite(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	var asked []string
	guard := func(file string) error {
		asked = append(asked, file)
		if filepath.Base(filepath.Dir(file)) == dotCodexDir {
			return errors.New("no")
		}
		return nil
	}
	all := Options{Claude: true, Codex: true, OpenCode: true, Pi: true, Guard: guard}
	if _, err := Install(repo, all); err == nil {
		t.Fatal("a refused write went ahead")
	}
	if entries, err := os.ReadDir(repo); err != nil || len(entries) != 0 {
		t.Errorf("a refused run wrote %v (%v)", entries, err)
	}
	for _, f := range []string{GuideFile, "AGENTS.md", "CLAUDE.md", ClaudeSettingsFile, CodexHooksFile, OpenCodePluginFile, PiExtensionFile} {
		if !slices.Contains(asked, filepath.Join(repo, filepath.FromSlash(f))) {
			t.Errorf("the guard wasn't asked about %s: %q", f, asked)
		}
	}
	all.Guard = nil
	if _, err := Install(repo, all); err != nil {
		t.Fatal(err)
	}
	before := read(t, repo, ClaudeSettingsFile)
	refuseAll := func(string) error { return errors.New("no") }
	if _, err := Remove(repo, Options{Guard: refuseAll}); err == nil {
		t.Error("a refused remove went ahead")
	}
	if missing(t, repo, GuideFile) || read(t, repo, ClaudeSettingsFile) != before {
		t.Error("a refused remove changed files")
	}
}

// A linked settings folder or file init-agents never wrote into (no
// record entry, no hook in it) is left without a word.
func TestRemoveIsQuietAboutLinksItNeverWrote(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "links")
	repo, elsewhere := t.TempDir(), t.TempDir()
	write(t, elsewhere, "settings.json", `{"theme": "dark"}`+"\n")
	symlink(t, elsewhere, filepath.Join(repo, ".claude"))
	changes, err := Remove(repo, Options{})
	if err != nil || len(changes) != 0 {
		t.Errorf("--remove with a linked .claude it never wrote: %q %v", summary(changes), err)
	}
}

// dotCodexDir is Codex's project folder.
const dotCodexDir = ".codex"
