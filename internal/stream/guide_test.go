package stream

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
)

// agent-guide prints the guide and writes nothing.
func TestAgentGuidePrintsTheGuide(t *testing.T) {
	t.Parallel()
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{agentGuideCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatal(err)
	}
	if out.String() != agentguide.Guide || errout.Len() != 0 {
		t.Errorf("agent-guide = %q (stderr %q), want the guide", out.String(), errout.String())
	}
}

// init-agents works from any folder of the checkout, at its root; a second
// run changes nothing; --remove takes it out.
func TestInitAgentsInACheckout(t *testing.T) {
	repo := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	sub := filepath.Join(repo, "src", "pkg")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(sub)
	run := func(args ...string) string {
		t.Helper()
		var out, errout bytes.Buffer
		if err := Run(t.Context(), args, strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("%q: %v\n%s", args, err, errout.String())
		}
		return out.String()
	}
	if got, want := run(initAgentsCmd), "created .entire/stream-guide.md\ncreated AGENTS.md\ncreated CLAUDE.md\n"; got != want {
		t.Errorf("init-agents printed %q, want %q", got, want)
	}
	for _, name := range []string{agentsMD, claudeMD, agentguide.GuideFile} {
		if _, err := os.Stat(filepath.Join(repo, name)); err != nil {
			t.Errorf("%s not at the checkout's root: %v", name, err)
		}
	}
	if got := run(initAgentsCmd); !strings.HasPrefix(got, "nothing to change") {
		t.Errorf("second init-agents printed %q", got)
	}
	if got := run(initAgentsCmd, "--remove"); !strings.Contains(got, "deleted .entire/stream-guide.md") {
		t.Errorf("init-agents --remove printed %q", got)
	}
	if _, err := os.Stat(filepath.Join(repo, agentsMD)); !os.IsNotExist(err) {
		t.Errorf("AGENTS.md left after --remove: %v", err)
	}
	// --pi adds the Pi extension at the checkout's root; --remove alone
	// takes it out with the rest.
	if got := run(initAgentsCmd, piFlag); !strings.Contains(got, "created "+agentguide.PiExtensionFile) {
		t.Errorf("init-agents --pi printed %q", got)
	}
	if got := run(initAgentsCmd, "--remove"); !strings.Contains(got, "deleted "+agentguide.PiExtensionFile) {
		t.Errorf("init-agents --remove printed %q", got)
	}
	if _, err := os.Stat(filepath.Join(repo, ".pi")); !os.IsNotExist(err) {
		t.Errorf(".pi left after --remove: %v", err)
	}
	// --claude, --codex and --opencode add the edit checks; --codex says how
	// to trust its hook; --remove alone takes them out.
	got := run(initAgentsCmd, claudeFlag, codexFlag, opencodeFlag)
	for _, want := range []string{"created " + agentguide.ClaudeSettingsFile, "created " + agentguide.CodexHooksFile, "created " + agentguide.OpenCodePluginFile, "run /hooks"} {
		if !strings.Contains(got, want) {
			t.Errorf("init-agents --claude --codex --opencode printed %q, want %q", got, want)
		}
	}
	if got := run(initAgentsCmd, codexFlag); strings.Contains(got, "/hooks") {
		t.Errorf("an unchanged hook repeats the note: %q", got)
	}
	got = run(initAgentsCmd, "--remove")
	for _, f := range []string{agentguide.ClaudeSettingsFile, agentguide.CodexHooksFile, agentguide.OpenCodePluginFile} {
		if !strings.Contains(got, "deleted "+f) {
			t.Errorf("init-agents --remove printed %q, want %s deleted", got, f)
		}
	}
	for _, d := range []string{dotClaude, dotCodex, ".opencode"} {
		if _, err := os.Stat(filepath.Join(repo, d)); !os.IsNotExist(err) {
			t.Errorf("%s left after --remove: %v", d, err)
		}
	}
}

// With core.symlinks=false (Git for Windows' default) git checks a
// committed CLAUDE.md -> AGENTS.md link out as a regular file holding
// agentsMD: init-agents reads git's index, leaves that file alone and
// puts the block in AGENTS.md, so git still sees the link unchanged.
func TestInitAgentsKeepsALinkCheckedOutAsAFile(t *testing.T) {
	repo := t.TempDir()
	gitIn := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo, "-c", "user.email=t@t", "-c", "user.name=t"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %q: %v\n%s", args, err, out)
		}
		return string(out)
	}
	gitIn("init", "-q")
	if err := os.WriteFile(filepath.Join(repo, agentsMD), []byte("# Shared\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(agentsMD, filepath.Join(repo, claudeMD)); err != nil {
		t.Skip("no symlinks here:", err)
	}
	gitIn("add", "-A")
	gitIn("commit", "-qm", "init")
	gitIn("config", "core.symlinks", "false")
	if err := os.Remove(filepath.Join(repo, claudeMD)); err != nil {
		t.Fatal(err)
	}
	gitIn("checkout", "--", claudeMD) // now a regular file holding agentsMD
	if info, err := os.Lstat(filepath.Join(repo, claudeMD)); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("CLAUDE.md isn't checked out as a regular file: %v", err)
	}
	t.Chdir(repo)
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{initAgentsCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("init-agents: %v\n%s", err, errout.String())
	}
	if status := gitIn("status", "--porcelain", "--", claudeMD); status != "" {
		t.Errorf("git sees CLAUDE.md changed: %q (init-agents printed %q)", status, out.String())
	}
	if !strings.Contains(gitIn("status", "--porcelain", "--", agentsMD), agentsMD) {
		t.Errorf("AGENTS.md didn't get the block: init-agents printed %q", out.String())
	}
}

// A checkout at the home folder (a dotfiles repository): its AGENTS.md,
// CLAUDE.md and hook files would be the user's own for every project (a
// parent folder's CLAUDE.md is read by every session under it), so every
// init-agents is refused there, plain and --remove too, and nothing is
// written. One whose .codex is CODEX_HOME: --codex is refused, --claude
// isn't.
func TestInitAgentsRefusesTheUsersOwnSettings(t *testing.T) {
	home := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", home).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	setHome(t, home)
	t.Chdir(home)
	run := func(args ...string) (string, error) {
		var out, errout bytes.Buffer
		err := Run(t.Context(), args, strings.NewReader(""), &out, &errout)
		return out.String(), err
	}
	for _, args := range [][]string{{claudeFlag}, {codexFlag}, {opencodeFlag}, {piFlag}, nil, {"--remove"}} {
		_, err := run(append([]string{initAgentsCmd}, args...)...)
		if err == nil || !strings.Contains(err.Error(), "nothing was written") || !strings.Contains(err.Error(), "home folder") {
			t.Errorf("%q at home: %v", args, err)
		}
	}
	if entries, _ := os.ReadDir(home); len(entries) != 1 { //nolint:errcheck // checked by count
		t.Errorf("a refusal wrote %d entries at home", len(entries)-1)
	}

	repo := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	setHome(t, t.TempDir())
	t.Setenv("CODEX_HOME", filepath.Join(repo, dotCodex))
	t.Chdir(repo)
	if _, err := run(initAgentsCmd, codexFlag); err == nil || !strings.Contains(err.Error(), codexFlag) {
		t.Errorf("--codex where .codex is CODEX_HOME: %v", err)
	}
	if out, err := run(initAgentsCmd, claudeFlag); err != nil || !strings.Contains(out, agentguide.ClaudeSettingsFile) {
		t.Errorf("--claude there: %v %q", err, out)
	}
}

// A dotfiles repository whose ~/.claude and ~/.codex link into it: those
// folders are the user's own settings whatever they are called, so
// --claude and --codex are refused there, and --codex from a worktree of
// it (whose Codex reads the primary's .codex) too; the worktree's own
// .claude isn't the user's and is written.
func TestInitAgentsRefusesSettingsLinkedIntoTheCheckout(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	home, repo := filepath.Join(tmp, "home"), filepath.Join(tmp, "dots")
	committedRepo(t, repo)
	for _, d := range []string{dotClaude, dotCodex} {
		if err := os.MkdirAll(filepath.Join(repo, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{dotClaude, dotCodex} {
		if err := os.Symlink(filepath.Join(repo, d), filepath.Join(home, d)); err != nil {
			t.Skip("no symlinks here:", err)
		}
	}
	setHome(t, home)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("CODEX_HOME", "")
	for _, flag := range []string{claudeFlag, codexFlag} {
		if _, err := initAgentsIn(t, repo, flag); err == nil || !strings.Contains(err.Error(), "nothing was written") {
			t.Errorf("%s in the dotfiles repository: %v", flag, err)
		}
	}
	linked := filepath.Join(tmp, "linked")
	gitAt(t, repo, "worktree", "add", "-q", "-b", "feature", linked)
	if _, err := initAgentsIn(t, linked, codexFlag); err == nil || !strings.Contains(err.Error(), codexFlag) {
		t.Errorf("--codex from a worktree of it: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repo, agentguide.CodexHooksFile)); !os.IsNotExist(err) {
		t.Errorf("the refusal wrote the Codex home: %v", err)
	}
	if out, err := initAgentsIn(t, linked, claudeFlag); err != nil || !strings.Contains(out, agentguide.ClaudeSettingsFile) {
		t.Errorf("--claude in the worktree: %v %q", err, out)
	}
}

// dotClaude is Claude Code's project folder.
const dotClaude = ".claude"

// The user's own settings are compared as files: a link spelled in
// another case than the folder (macOS's file system ignores case), a HOME
// in another case, and a link to a folder the repository hasn't made yet
// are all the user's settings, and nothing is written.
func TestInitAgentsRefusesSettingsWhateverTheSpelling(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	if err := os.Mkdir(filepath.Join(tmp, "CaseProbe"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := os.Stat(filepath.Join(tmp, "caseprobe"))
	caseless := err == nil

	t.Run("a link to a folder not made yet", func(t *testing.T) {
		tmp := realDir(t, t.TempDir())
		home, repo := filepath.Join(tmp, "home"), filepath.Join(tmp, "dots")
		committedRepo(t, repo)
		if err := os.MkdirAll(home, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, d := range []string{dotClaude, dotCodex} {
			if err := os.Symlink(filepath.Join(repo, d), filepath.Join(home, d)); err != nil {
				t.Skip("no symlinks here:", err)
			}
		}
		setHome(t, home)
		t.Setenv("CLAUDE_CONFIG_DIR", "")
		t.Setenv("CODEX_HOME", "")
		for _, flag := range []string{claudeFlag, codexFlag} {
			if _, err := initAgentsIn(t, repo, flag); err == nil || !strings.Contains(err.Error(), "nothing was written") {
				t.Errorf("%s: %v", flag, err)
			}
		}
		for _, d := range []string{dotClaude, dotCodex} {
			if _, err := os.Stat(filepath.Join(repo, d)); !os.IsNotExist(err) {
				t.Errorf("%s was made: %v", d, err)
			}
		}
	})
	t.Run("another case", func(t *testing.T) {
		if !caseless {
			t.Skip("a file system that tells case apart: another case is another folder")
		}
		tmp := realDir(t, t.TempDir())
		home, repo := filepath.Join(tmp, "home"), filepath.Join(tmp, "Dotfiles")
		committedRepo(t, repo)
		if err := os.MkdirAll(filepath.Join(repo, dotClaude), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(home, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(tmp, "dotfiles", dotClaude), filepath.Join(home, dotClaude)); err != nil {
			t.Skip("no symlinks here:", err)
		}
		setHome(t, home)
		t.Setenv("CLAUDE_CONFIG_DIR", "")
		if _, err := initAgentsIn(t, repo, claudeFlag); err == nil {
			t.Error("--claude through a link spelled in another case went ahead")
		}
		// HOME spelled in another case than the checkout.
		setHome(t, strings.ToLower(repo))
		if _, err := initAgentsIn(t, repo, piFlag); err == nil {
			t.Error("--pi at a home folder spelled in another case went ahead")
		}
	})
}

// claudeFlag is init-agents' --claude.
const claudeFlag = "--claude"

// codexFlag is init-agents' --codex.
const codexFlag = "--codex"

// The routes into the user's own settings, each stopped by the check every
// write passes right before it happens: per-file links into the
// repository (stow), a relative link through a linked home, a
// CLAUDE_CONFIG_DIR inside the repository the plugin doesn't see (the
// folder looks like Claude Code's own), and --remove in a home-folder
// repository.
func TestInitAgentsNeverWritesTheUsersSettings(t *testing.T) {
	setup := func(t *testing.T) (tmp, home, repo string) {
		tmp = realDir(t, t.TempDir())
		home, repo = filepath.Join(tmp, "home"), filepath.Join(tmp, "dotfiles")
		committedRepo(t, repo)
		if err := os.MkdirAll(home, 0o755); err != nil {
			t.Fatal(err)
		}
		setHome(t, home)
		t.Setenv("CLAUDE_CONFIG_DIR", "")
		t.Setenv("CODEX_HOME", "")
		return tmp, home, repo
	}
	link := func(t *testing.T, target, at string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, at); err != nil {
			t.Skip("no symlinks here:", err)
		}
	}
	t.Run("per-file links", func(t *testing.T) {
		_, home, repo := setup(t)
		link(t, filepath.Join("..", "..", "dotfiles", agentguide.ClaudeSettingsFile), filepath.Join(home, agentguide.ClaudeSettingsFile))
		link(t, filepath.Join("..", "..", "dotfiles", agentguide.CodexHooksFile), filepath.Join(home, agentguide.CodexHooksFile))
		for _, flag := range []string{claudeFlag, codexFlag} {
			if _, err := initAgentsIn(t, repo, flag); err == nil || !strings.Contains(err.Error(), "own agent settings") {
				t.Errorf("%s: %v", flag, err)
			}
		}
		for _, f := range []string{agentguide.ClaudeSettingsFile, agentguide.CodexHooksFile} {
			if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
				t.Errorf("%s written: %v", f, err)
			}
		}
	})
	t.Run("a relative link through a linked home", func(t *testing.T) {
		tmp, home, repo := setup(t)
		link(t, filepath.Join("..", "dotfiles", dotClaude), filepath.Join(home, dotClaude))
		homeLink := filepath.Join(tmp, "homelink")
		link(t, home, homeLink)
		setHome(t, homeLink)
		if _, err := initAgentsIn(t, repo, claudeFlag); err == nil {
			t.Error("--claude went ahead")
		}
		if _, err := os.Stat(filepath.Join(repo, agentguide.ClaudeSettingsFile)); !os.IsNotExist(err) {
			t.Errorf("written: %v", err)
		}
	})
	t.Run("a settings folder the variable names unseen", func(t *testing.T) {
		_, _, repo := setup(t)
		writeFile(t, filepath.Join(repo, dotClaude, "history.jsonl"), "{}\n")
		writeFile(t, filepath.Join(repo, dotClaude, "projects", "x", "s.jsonl"), "{}\n")
		if _, err := initAgentsIn(t, repo, claudeFlag); err == nil || !strings.Contains(err.Error(), "looks like an agent's own settings folder") || !strings.Contains(err.Error(), "history.jsonl") {
			t.Errorf("--claude into a folder like Claude Code's own: %v", err)
		}
		if _, err := os.Stat(filepath.Join(repo, agentguide.ClaudeSettingsFile)); !os.IsNotExist(err) {
			t.Errorf("written: %v", err)
		}
	})
	t.Run("--remove at home", func(t *testing.T) {
		_, home, _ := setup(t)
		if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", home).CombinedOutput(); err != nil {
			t.Fatalf("git init: %v\n%s", err, out)
		}
		settings := `{"hooks": {"PreToolUse": [{"matcher": "Edit", "hooks": [{"type": "command", "command": "` + strings.ReplaceAll(agentguide.CheckEditCommand(agentguide.Claude), `"`, `\"`) + `"}]}]}}` + "\n"
		writeFile(t, filepath.Join(home, agentguide.ClaudeSettingsFile), settings)
		if _, err := initAgentsIn(t, home, "--remove"); err == nil {
			t.Error("--remove at home went ahead")
		}
		if data, err := os.ReadFile(filepath.Join(home, agentguide.ClaudeSettingsFile)); err != nil || string(data) != settings {
			t.Errorf("the global settings changed: %q %v", data, err)
		}
	})
}

// Plain init-agents in a dotfiles repository that is ~/.claude (or
// ~/.codex) would write Claude Code's global memory (~/.claude/CLAUDE.md)
// or Codex's global AGENTS.md: refused, nothing written.
func TestInitAgentsRefusesASettingsFolderCheckout(t *testing.T) {
	for _, d := range []string{dotClaude, dotCodex} {
		t.Run(d, func(t *testing.T) {
			tmp := realDir(t, t.TempDir())
			home := filepath.Join(tmp, "home")
			repo := filepath.Join(home, d)
			committedRepo(t, repo)
			setHome(t, home)
			t.Setenv("CLAUDE_CONFIG_DIR", "")
			t.Setenv("CODEX_HOME", "")
			if _, err := initAgentsIn(t, repo); err == nil || !strings.Contains(err.Error(), "nothing was written") {
				t.Errorf("plain init-agents in %s: %v", d, err)
			}
			for _, f := range []string{agentsMD, claudeMD, agentguide.GuideFile} {
				if _, err := os.Stat(filepath.Join(repo, f)); !os.IsNotExist(err) {
					t.Errorf("%s written: %v", f, err)
				}
			}
		})
	}
}

// OpenCode's and Pi's global folders linked into the repository, to
// folders it hasn't made yet: --opencode and --pi are refused at planning,
// before anything is written or any folder made.
func TestInitAgentsRefusesDanglingGlobalPluginFolders(t *testing.T) {
	for _, c := range []struct {
		flag, global, local string
	}{
		{opencodeFlag, filepath.Join(".config", "opencode"), ".opencode"},
		{piFlag, filepath.Join(".pi", "agent"), ".pi"},
	} {
		t.Run(c.flag, func(t *testing.T) {
			tmp := realDir(t, t.TempDir())
			home, repo := filepath.Join(tmp, "home"), filepath.Join(tmp, "home", "dot")
			committedRepo(t, repo)
			setHome(t, home)
			t.Setenv("XDG_CONFIG_HOME", "")
			at := filepath.Join(home, c.global)
			if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(repo, c.local), at); err != nil {
				t.Skip("no symlinks here:", err)
			}
			if _, err := initAgentsIn(t, repo, c.flag); err == nil || !strings.Contains(err.Error(), "nothing was written") {
				t.Errorf("%s: %v", c.flag, err)
			}
			for _, f := range []string{c.local, agentsMD, dotEntire} {
				if _, err := os.Lstat(filepath.Join(repo, f)); !os.IsNotExist(err) {
					t.Errorf("%s made: %v", f, err)
				}
			}
		})
	}
}

// Files and folders init-agents writes at a checkout's root.
const (
	claudeMD  = "CLAUDE.md"
	dotEntire = ".entire"
)

// The by-contents check looks only at the agent folders hooks go in, and
// only for what an agent's own home has together: an ordinary repository
// whose root has projects/ (an Angular workspace), sessions/ or auth.json
// (a PHP app), or whose .claude has projects/ alone, is written; one
// installed and then given projects/ is removed; a .claude that has what
// Claude Code's home has (projects/ and history.jsonl) is refused.
func TestInitAgentsOrdinaryRepositoriesAreWritten(t *testing.T) {
	setup := func(t *testing.T, files ...string) string {
		t.Helper()
		tmp := realDir(t, t.TempDir())
		repo := filepath.Join(tmp, "app")
		committedRepo(t, repo)
		setHome(t, filepath.Join(tmp, "home"))
		t.Setenv("CLAUDE_CONFIG_DIR", "")
		t.Setenv("CODEX_HOME", "")
		for _, f := range files {
			writeFile(t, filepath.Join(repo, f), "x\n")
		}
		return repo
	}
	for name, files := range map[string][]string{
		"projects at the root":          {"projects/web/angular.json"},
		"sessions at the root":          {"sessions/a.txt"},
		"auth.json and composer.json":   {authJSON, "composer.json"},
		"a .claude with projects alone": {".claude/projects/notes.md"},
		"a .codex with config.toml":     {".codex/config.toml"},
	} {
		t.Run(name, func(t *testing.T) {
			repo := setup(t, files...)
			if out, err := initAgentsIn(t, repo); err != nil {
				t.Fatalf("plain init-agents: %v\n%s", err, out)
			}
			if out, err := initAgentsIn(t, repo, claudeFlag, codexFlag, opencodeFlag, piFlag); err != nil {
				t.Fatalf("with the hooks: %v\n%s", err, out)
			}
			if out, err := initAgentsIn(t, repo, "--remove"); err != nil {
				t.Fatalf("--remove: %v\n%s", err, out)
			}
		})
	}
	t.Run("projects added after the install", func(t *testing.T) {
		repo := setup(t)
		if out, err := initAgentsIn(t, repo, claudeFlag); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		writeFile(t, filepath.Join(repo, "projects", "a"), "x\n")
		writeFile(t, filepath.Join(repo, dotClaude, "projects", "a"), "x\n")
		writeFile(t, filepath.Join(repo, dotClaude, "history.jsonl"), "x\n")
		if out, err := initAgentsIn(t, repo, "--remove"); err != nil {
			t.Errorf("--remove: %v\n%s", err, out)
		}
		if _, err := os.Stat(filepath.Join(repo, agentsMD)); !os.IsNotExist(err) {
			t.Errorf("AGENTS.md left: %v", err)
		}
	})
	t.Run("a .claude like Claude Code's home", func(t *testing.T) {
		repo := setup(t, ".claude/projects/x/s.jsonl", ".claude/history.jsonl")
		if _, err := initAgentsIn(t, repo, claudeFlag); err == nil || !strings.Contains(err.Error(), "looks like an agent's own settings folder") {
			t.Errorf("--claude: %v", err)
		}
		if _, err := os.Stat(filepath.Join(repo, agentguide.ClaudeSettingsFile)); !os.IsNotExist(err) {
			t.Errorf("written: %v", err)
		}
	})
}

// A checkout that has what an agent's own home has together, whatever its
// name (a CODEX_HOME or CLAUDE_CONFIG_DIR kept in git under another name),
// is refused altogether; one in Droid's or Cursor's global folder too.
func TestInitAgentsRefusesAHomeByAnyName(t *testing.T) {
	for name, files := range map[string][]string{
		"codex-home":    {authJSON, "config.toml", "sessions/s.jsonl"},
		"claude-config": {"projects/x/s.jsonl", "history.jsonl"},
	} {
		t.Run(name, func(t *testing.T) {
			tmp := realDir(t, t.TempDir())
			repo := filepath.Join(tmp, "cfg", name)
			committedRepo(t, repo)
			setHome(t, filepath.Join(tmp, "home"))
			t.Setenv("CLAUDE_CONFIG_DIR", "")
			t.Setenv("CODEX_HOME", "")
			for _, f := range files {
				writeFile(t, filepath.Join(repo, f), "x\n")
			}
			if _, err := initAgentsIn(t, repo); err == nil || !strings.Contains(err.Error(), "looks like an agent's own settings folder") {
				t.Errorf("plain init-agents: %v", err)
			}
			if _, err := os.Stat(filepath.Join(repo, agentsMD)); !os.IsNotExist(err) {
				t.Errorf("written: %v", err)
			}
		})
	}
	for _, d := range []string{".factory", ".cursor"} {
		t.Run(d, func(t *testing.T) {
			tmp := realDir(t, t.TempDir())
			home := filepath.Join(tmp, "home")
			repo := filepath.Join(home, d)
			committedRepo(t, repo)
			setHome(t, home)
			if _, err := initAgentsIn(t, repo); err == nil || !strings.Contains(err.Error(), "nothing was written") {
				t.Errorf("plain init-agents in %s: %v", d, err)
			}
		})
	}
}

// The root's by-combination check takes all of what an agent's home has:
// a Composer auth.json beside a Hugo config.toml, or an Express sessions/
// beside an auth.json, is an ordinary repository; a real Codex home (all
// three) is refused on install, and --remove is never refused by it.
func TestInitAgentsRootCombinationsAreNarrow(t *testing.T) {
	setup := func(t *testing.T, files ...string) string {
		t.Helper()
		tmp := realDir(t, t.TempDir())
		repo := filepath.Join(tmp, "repo")
		committedRepo(t, repo)
		setHome(t, filepath.Join(tmp, "home"))
		t.Setenv("CLAUDE_CONFIG_DIR", "")
		t.Setenv("CODEX_HOME", "")
		for _, f := range files {
			writeFile(t, filepath.Join(repo, f), "x\n")
		}
		return repo
	}
	for name, files := range map[string][]string{
		"composer and hugo": {authJSON, "composer.json", "config.toml"},
		"express":           {authJSON, "sessions/store.js"},
	} {
		t.Run(name, func(t *testing.T) {
			if out, err := initAgentsIn(t, setup(t, files...)); err != nil {
				t.Errorf("init-agents: %v\n%s", err, out)
			}
		})
	}
	t.Run("a Codex home", func(t *testing.T) {
		repo := setup(t, authJSON, "config.toml", "sessions/s.jsonl")
		if _, err := initAgentsIn(t, repo); err == nil {
			t.Error("init-agents in a Codex home went ahead")
		}
		if out, err := initAgentsIn(t, repo, "--remove"); err != nil {
			t.Errorf("--remove: %v\n%s", err, out)
		}
	})
}

// setHome makes dir the user's home folder until the test ends, as
// os.UserHomeDir finds it: HOME, and USERPROFILE on Windows.
func setHome(t *testing.T, dir string) {
	t.Helper()
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
}

// opencodeFlag is init-agents' --opencode.
const opencodeFlag = "--opencode"

// piFlag is init-agents' --pi.
const piFlag = "--pi"
