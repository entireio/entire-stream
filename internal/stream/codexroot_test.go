package stream

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
)

// gitAt runs git in dir, with an identity and file submodules allowed.
func gitAt(t *testing.T, dir string, args ...string) {
	t.Helper()
	full := append([]string{"-C", dir, "-c", "user.email=t@t", "-c", "user.name=t", "-c", "protocol.file.allow=always", "-c", "init.defaultBranch=main"}, args...)
	if out, err := exec.CommandContext(t.Context(), "git", full...).CombinedOutput(); err != nil {
		t.Fatalf("git %q: %v\n%s", args, err, out)
	}
}

// committedRepo is a new repository at dir with one commit.
func committedRepo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	gitAt(t, dir, "init", "-q")
	gitAt(t, dir, "commit", "-q", "--allow-empty", "-m", "init")
}

// realDir is dir with its links resolved (macOS's /var is /private/var).
func realDir(t *testing.T, dir string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// initAgentsIn runs init-agents in dir.
//
// It goes back to the folder it was in when Run returns, with os.Chdir: not
// t.Chdir, which keeps the folder it left open until the test ends (to go
// back to it), and on Windows an open folder can't be renamed or removed.
func initAgentsIn(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	prev, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil { //nolint:usetesting // t.Chdir keeps the folder it leaves open
		t.Fatal(err)
	}
	defer func() {
		if err := os.Chdir(prev); err != nil { //nolint:usetesting // as above
			t.Fatal(err)
		}
	}()
	var out, errout bytes.Buffer
	err = Run(t.Context(), append([]string{initAgentsCmd}, args...), strings.NewReader(""), &out, &errout)
	return out.String(), err
}

func hasCheckEdit(t *testing.T, file string) bool {
	t.Helper()
	data, err := os.ReadFile(file)
	return err == nil && strings.Contains(string(data), "entire stream check-edit --agent codex")
}

// In a linked worktree Codex reads the primary checkout's hooks file:
// init-agents --codex adds the hook there (and in the worktree's own, the
// one committed with the branch), says so, and --remove takes it out of
// both.
func TestInitAgentsCodexInALinkedWorktree(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)

	out, err := initAgentsIn(t, linked, "--codex")
	if err != nil {
		t.Fatal(err)
	}
	primaryFile := filepath.Join(primary, agentguide.CodexHooksFile)
	for _, want := range []string{"created " + agentguide.CodexHooksFile, "created " + primaryFile, "uncommitted change", "run /hooks"} {
		if !strings.Contains(out, want) {
			t.Errorf("init-agents --codex printed %q, want %q", out, want)
		}
	}
	for _, f := range []string{primaryFile, filepath.Join(linked, agentguide.CodexHooksFile)} {
		if !hasCheckEdit(t, f) {
			t.Errorf("no check-edit hook in %s", f)
		}
	}
	for _, f := range []string{agentsMD, agentguide.GuideFile} {
		if _, err := os.Stat(filepath.Join(primary, f)); !os.IsNotExist(err) {
			t.Errorf("%s written in the primary checkout: %v", f, err)
		}
	}
	if out, err := initAgentsIn(t, linked, "--codex"); err != nil || !strings.HasPrefix(out, "nothing to change") {
		t.Errorf("second run printed %q (%v)", out, err)
	}

	out, err = initAgentsIn(t, linked, "--remove")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "deleted "+primaryFile) {
		t.Errorf("init-agents --remove printed %q", out)
	}
	for _, d := range []string{filepath.Join(primary, dotCodex), filepath.Join(primary, dotEntire), filepath.Join(linked, dotCodex)} {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Errorf("%s left after --remove: %v", d, err)
		}
	}
}

// A .bare layout (git clone --bare into .bare, a .git file pointing to it):
// Codex reads the layout root's file.
func TestInitAgentsCodexInABareLayout(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	seed, layout := filepath.Join(tmp, "seed"), filepath.Join(tmp, "layout")
	committedRepo(t, seed)
	gitAt(t, tmp, "clone", "-q", "--bare", seed, filepath.Join(layout, ".bare"))
	if err := os.WriteFile(filepath.Join(layout, ".git"), []byte("gitdir: ./.bare\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	feature := filepath.Join(layout, "feature")
	gitAt(t, layout, "worktree", "add", "-q", "-b", "feature", feature)
	if _, err := initAgentsIn(t, feature, "--codex"); err != nil {
		t.Fatal(err)
	}
	if !hasCheckEdit(t, filepath.Join(layout, agentguide.CodexHooksFile)) {
		t.Error("no check-edit hook in the layout root's file")
	}
}

// Where the file Codex reads can't be placed with confidence, init-agents
// --codex writes nothing and says why; --remove still cleans the checkout.
func TestInitAgentsCodexRefusesUnclearLayouts(t *testing.T) {
	cases := map[string]func(t *testing.T, tmp string) string{
		"separate git dir": func(t *testing.T, tmp string) string {
			primary := filepath.Join(tmp, "main")
			gitAt(t, tmp, "init", "-q", "--separate-git-dir", filepath.Join(tmp, "storage"), primary)
			gitAt(t, primary, "commit", "-q", "--allow-empty", "-m", "init")
			linked := filepath.Join(tmp, "linked")
			gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
			return linked
		},
		"submodule worktree": func(t *testing.T, tmp string) string {
			sub, super := filepath.Join(tmp, "sub"), filepath.Join(tmp, "super")
			committedRepo(t, sub)
			committedRepo(t, super)
			gitAt(t, super, "submodule", "add", "-q", sub, "sub")
			linked := filepath.Join(tmp, "sub-linked")
			gitAt(t, filepath.Join(super, "sub"), "worktree", "add", "-q", "-b", "feature", linked)
			return linked
		},
		"moved worktree": func(t *testing.T, tmp string) string {
			primary := filepath.Join(tmp, "main")
			committedRepo(t, primary)
			gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", filepath.Join(tmp, "linked"))
			moved := filepath.Join(tmp, "moved")
			if err := os.Rename(filepath.Join(tmp, "linked"), moved); err != nil {
				t.Fatal(err)
			}
			return moved
		},
		"linked .codex in the primary": func(t *testing.T, tmp string) string {
			primary := filepath.Join(tmp, "main")
			committedRepo(t, primary)
			if err := os.Symlink(t.TempDir(), filepath.Join(primary, dotCodex)); err != nil {
				t.Skip("no symlinks here:", err)
			}
			linked := filepath.Join(tmp, "linked")
			gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
			return linked
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			tmp := realDir(t, t.TempDir())
			dir := setup(t, tmp)
			before := snapshot(t, tmp)
			out, err := initAgentsIn(t, dir, "--codex")
			if err == nil {
				t.Fatalf("init-agents --codex went ahead: %q", out)
			}
			if msg := err.Error(); !strings.Contains(msg, "Nothing was written") && !strings.Contains(msg, "refusing") {
				t.Errorf("refusal %q doesn't say why", err)
			}
			if after := snapshot(t, tmp); after != before {
				t.Errorf("a refusal changed files:\nbefore %s\nafter  %s", before, after)
			}
			// A plain --remove, without a claim, says nothing of Codex's file.
			if out, err := initAgentsIn(t, dir, "--remove"); err != nil || strings.Contains(out, "didn't look") {
				t.Errorf("--remove here: %v (%q)", err, out)
			}
		})
	}
}

// snapshot lists the files under dir outside git's directories.
func snapshot(t *testing.T, dir string) string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "storage" || d.Name() == ".bare") {
			return filepath.SkipDir
		}
		files = append(files, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(files, " ")
}

// A checkout that isn't a linked worktree (a plain one, a submodule, one
// with a separate git directory) reads its own file, as before.
func TestCodexHooksRootOfOtherCheckouts(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	plain := filepath.Join(tmp, "plain")
	committedRepo(t, plain)
	separate := filepath.Join(tmp, "separate")
	gitAt(t, tmp, "init", "-q", "--separate-git-dir", filepath.Join(tmp, "storage"), separate)
	sub, super := filepath.Join(tmp, "sub"), filepath.Join(tmp, "super")
	committedRepo(t, sub)
	committedRepo(t, super)
	gitAt(t, super, "submodule", "add", "-q", sub, "sub")
	for _, dir := range []string{plain, separate, filepath.Join(super, "sub")} {
		if root, err := codexHooksRoot(t.Context(), dir); root.dir != "" || err != nil {
			t.Errorf("%s: Codex reads %q (%v), want its own file", dir, root.dir, err)
		}
	}
}

// --remove in a worktree takes the hook out of the file Codex reads only
// when that worktree's --codex put it there, and no other worktree's
// still wants it, and the primary hasn't committed it.
func TestInitAgentsRemoveLeavesTheHookOthersWant(t *testing.T) {
	mustRun := func(t *testing.T, dir string, args ...string) string {
		t.Helper()
		out, err := initAgentsIn(t, dir, args...)
		if err != nil {
			t.Fatalf("init-agents %q in %s: %v\n%s", args, dir, err, out)
		}
		return out
	}

	t.Run("committed in the primary", func(t *testing.T) {
		tmp := realDir(t, t.TempDir())
		primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
		committedRepo(t, primary)
		mustRun(t, primary, "--codex")
		gitAt(t, primary, "add", "-A")
		gitAt(t, primary, "commit", "-q", "-m", "hooks")
		gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
		if out := mustRun(t, linked, "--codex"); !strings.Contains(out, "nothing to change") || !strings.Contains(out, "Codex reads its hooks in this worktree from "+filepath.Join(primary, agentguide.CodexHooksFile)) {
			t.Errorf("--codex in the worktree printed %q", out)
		}
		mustRun(t, linked, "--remove")
		if st := gitOut(t, primary, "status", "--porcelain"); st != "" {
			t.Errorf("--remove in the worktree changed the primary: %q", st)
		}
	})

	t.Run("two worktrees", func(t *testing.T) {
		tmp := realDir(t, t.TempDir())
		primary := filepath.Join(tmp, "main")
		committedRepo(t, primary)
		w1, w2 := filepath.Join(tmp, "w1"), filepath.Join(tmp, "w2")
		gitAt(t, primary, "worktree", "add", "-q", "-b", "one", w1)
		gitAt(t, primary, "worktree", "add", "-q", "-b", "two", w2)
		mustRun(t, w1, "--codex")
		mustRun(t, w2, "--codex")
		primaryFile := filepath.Join(primary, agentguide.CodexHooksFile)
		if out := mustRun(t, w1, "--remove"); !strings.Contains(out, "still used by "+w2) {
			t.Errorf("--remove in w1 printed %q", out)
		}
		if !hasCheckEdit(t, primaryFile) {
			t.Fatal("w1's --remove took out the hook w2 wants")
		}
		mustRun(t, w2, "--remove")
		if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
			t.Errorf("the last worktree's --remove left the hook: %v", err)
		}
	})

	t.Run("a worktree that only used --claude", func(t *testing.T) {
		tmp := realDir(t, t.TempDir())
		primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
		committedRepo(t, primary)
		mustRun(t, primary, "--codex") // the primary's own, uncommitted
		gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
		mustRun(t, linked, "--claude")
		before := snapshot(t, primary)
		mustRun(t, linked, "--remove")
		if after := snapshot(t, primary); after != before || !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
			t.Errorf("--remove in a --claude worktree changed the primary:\nbefore %s\nafter  %s", before, after)
		}
		// --codex in the worktree finds the primary's own hook: not claimed,
		// so --remove still leaves it.
		mustRun(t, linked, "--codex")
		mustRun(t, linked, "--remove")
		if !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
			t.Error("--remove took out the primary's own hook")
		}
	})
}

// A failure writing the file Codex reads (a read-only folder) leaves the
// worktree as it was, and the trust note isn't printed.
func TestInitAgentsCodexPrimaryWriteFails(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	codexDir := filepath.Join(primary, dotCodex)
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(codexDir, "hooks.json"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(codexDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(codexDir, 0o755); err != nil {
			t.Error(err)
		}
	})
	before := snapshot(t, linked)
	out, err := initAgentsIn(t, linked, "--codex")
	if err == nil {
		t.Skip("the read-only folder was written (running as root?)")
	}
	if strings.Contains(out, "/hooks") {
		t.Errorf("the trust note was printed on a failure: %q", out)
	}
	if after := snapshot(t, linked); after != before {
		t.Errorf("a failed write in the primary changed the worktree:\nbefore %s\nafter  %s", before, after)
	}
}

// A submodule's linked worktree is refused as one, whatever its
// superproject's layout (here a separate git directory).
func TestCodexHooksRootNamesASubmoduleOfASeparateGitDir(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	sub, super := filepath.Join(tmp, "sub"), filepath.Join(tmp, "super")
	committedRepo(t, sub)
	gitAt(t, tmp, "init", "-q", "--separate-git-dir", filepath.Join(tmp, "storage"), super)
	gitAt(t, super, "commit", "-q", "--allow-empty", "-m", "init")
	gitAt(t, super, "submodule", "add", "-q", sub, "sub")
	linked := filepath.Join(tmp, "sub-linked")
	gitAt(t, filepath.Join(super, "sub"), "worktree", "add", "-q", "-b", "feature", linked)
	if _, err := codexHooksRoot(t.Context(), linked); err == nil || !strings.Contains(err.Error(), "submodule") {
		t.Errorf("codexHooksRoot = %v, want a submodule refusal", err)
	}
}

// A run that wrote the file Codex reads and then failed in the worktree
// still claims the hook there: the next run gives the trust note, and
// --remove takes it out.
func TestInitAgentsCodexClaimSurvivesAFailedRun(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	codexDir := filepath.Join(linked, dotCodex)
	if err := os.Mkdir(codexDir, 0o555); err != nil {
		t.Fatal(err)
	}
	if _, err := initAgentsIn(t, linked, "--codex"); err == nil {
		t.Skip("the read-only folder was written (running as root?)")
	}
	if !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
		t.Fatal("the primary's file wasn't written first")
	}
	if err := os.Chmod(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	out, err := initAgentsIn(t, linked, "--codex")
	if err != nil || !strings.Contains(out, "run /hooks") {
		t.Errorf("the second --codex printed %q (%v), want the trust note", out, err)
	}
	if _, err := initAgentsIn(t, linked, "--remove"); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{dotCodex, dotEntire} {
		if _, err := os.Stat(filepath.Join(primary, d)); !os.IsNotExist(err) {
			t.Errorf("primary's %s left after --remove: %v", d, err)
		}
	}
}

// A worktree deleted without git worktree prune doesn't hold the hook in
// the primary forever.
func TestInitAgentsCodexGoneWorktreeClaims(t *testing.T) {
	setup := func(t *testing.T) (primary, w1, w2 string) {
		tmp := realDir(t, t.TempDir())
		primary, w1, w2 = filepath.Join(tmp, "main"), filepath.Join(tmp, "w1"), filepath.Join(tmp, "w2")
		committedRepo(t, primary)
		gitAt(t, primary, "worktree", "add", "-q", "-b", "one", w1)
		gitAt(t, primary, "worktree", "add", "-q", "-b", "two", w2)
		return primary, w1, w2
	}
	run := func(t *testing.T, dir string, args ...string) string {
		t.Helper()
		out, err := initAgentsIn(t, dir, args...)
		if err != nil {
			t.Fatalf("init-agents %q in %s: %v\n%s", args, dir, err, out)
		}
		return out
	}
	gone := func(t *testing.T, primary string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
			t.Errorf("the hook is left in the primary: %v", err)
		}
	}
	t.Run("deleted before the other's install", func(t *testing.T) {
		primary, w1, w2 := setup(t)
		run(t, w1, "--codex")
		if err := os.RemoveAll(w1); err != nil {
			t.Fatal(err)
		}
		run(t, w2, "--codex")
		run(t, w2, "--remove")
		gone(t, primary)
	})
	t.Run("deleted after leaving it to the other", func(t *testing.T) {
		primary, w1, w2 := setup(t)
		run(t, w1, "--codex")
		run(t, w2, "--codex")
		run(t, w1, "--remove") // left for w2
		if err := os.RemoveAll(w2); err != nil {
			t.Fatal(err)
		}
		// No one claims it now: w1, asked (--codex), says where to remove
		// it from.
		if out := run(t, w1, "--remove", "--codex"); !strings.Contains(out, "run entire stream init-agents --remove in "+primary) {
			t.Errorf("--remove of an unclaimed hook printed %q", out)
		}
		run(t, primary, "--remove")
		gone(t, primary)
	})
}

// --remove in a worktree whose --codex didn't put the hook in the file
// Codex reads says it left it.
func TestInitAgentsRemoveSaysItLeftThePrimarysHook(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	if _, err := initAgentsIn(t, primary, "--codex"); err != nil {
		t.Fatal(err)
	}
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	// Not asked about Codex: nothing said of the primary's file.
	if out, err := initAgentsIn(t, linked, "--remove"); err != nil || strings.Contains(out, "left the hook") {
		t.Errorf("a plain --remove printed %q (%v)", out, err)
	}
	out, err := initAgentsIn(t, linked, "--remove", "--codex")
	want := "left the hook in " + filepath.Join(primary, agentguide.CodexHooksFile) + ": this worktree's init-agents --codex didn't put it there"
	if err != nil || !strings.Contains(out, want) {
		t.Errorf("--remove printed %q (%v), want %q", out, err, want)
	}
}

// A repository whose git directory sets core.worktree is refused, but not
// as a submodule.
func TestCodexHooksRootCoreWorktreeIsNotASubmodule(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	gitAt(t, primary, "config", "core.worktree", primary)
	_, err := codexHooksRoot(t.Context(), linked)
	if err == nil || strings.Contains(err.Error(), "submodule") || !strings.Contains(err.Error(), "core.worktree") {
		t.Errorf("codexHooksRoot = %v, want a core.worktree refusal", err)
	}
}

// The primary checkout's own --codex claims its hook too, so a worktree's
// --remove leaves it; and the primary's --remove leaves its file's hook
// while a worktree still claims it.
func TestInitAgentsCodexPrimaryAndWorktreeClaims(t *testing.T) {
	setup := func(t *testing.T) (primary, linked string) {
		tmp := realDir(t, t.TempDir())
		primary, linked = filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
		committedRepo(t, primary)
		gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
		if out, err := initAgentsIn(t, linked, "--codex"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return primary, linked
	}
	run := func(t *testing.T, dir string, args ...string) string {
		t.Helper()
		out, err := initAgentsIn(t, dir, args...)
		if err != nil {
			t.Fatalf("init-agents %q in %s: %v\n%s", args, dir, err, out)
		}
		return out
	}
	t.Run("primary asks after the worktree", func(t *testing.T) {
		primary, linked := setup(t)
		run(t, primary, "--codex")
		if out := run(t, linked, "--remove"); !strings.Contains(out, "still used by the primary checkout") {
			t.Errorf("--remove in the worktree printed %q", out)
		}
		if !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
			t.Error("the worktree's --remove took out the hook the primary asked for")
		}
	})
	t.Run("primary removes while the worktree claims", func(t *testing.T) {
		primary, linked := setup(t)
		if out := run(t, primary, "--remove"); !strings.Contains(out, "still used by "+linked) {
			t.Errorf("--remove in the primary printed %q", out)
		}
		if !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
			t.Fatal("the primary's --remove took out the hook the worktree claims")
		}
		run(t, linked, "--remove")
		for _, d := range []string{dotCodex, dotEntire} {
			if _, err := os.Stat(filepath.Join(primary, d)); !os.IsNotExist(err) {
				t.Errorf("primary's %s left after the worktree's --remove: %v", d, err)
			}
		}
	})
}

// Two --removes at once: each deletes its claim before reading the
// other's, so the second to look removes the hook. Here the first has
// deleted its claim (and not yet looked) when the second runs.
func TestInitAgentsCodexConcurrentRemoves(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary := filepath.Join(tmp, "main")
	committedRepo(t, primary)
	w1, w2 := filepath.Join(tmp, "w1"), filepath.Join(tmp, "w2")
	gitAt(t, primary, "worktree", "add", "-q", "-b", "one", w1)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "two", w2)
	for _, w := range []string{w1, w2} {
		if out, err := initAgentsIn(t, w, "--codex"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	r1, err := codexHooksRoot(t.Context(), w1)
	if err != nil {
		t.Fatal(err)
	}
	if err := r1.unclaim(); err != nil {
		t.Fatal(err)
	}
	if out, err := initAgentsIn(t, w2, "--remove"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("both removes left the hook: %v", err)
	}
	if out, err := initAgentsIn(t, w1, "--remove"); err != nil {
		t.Errorf("the other --remove: %v\n%s", err, out)
	}
}

// Without git's layout no claim file is read, written or deleted: never
// one relative to the working folder.
func TestCodexClaimNeedsAGitDir(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.WriteFile(codexClaimFile, []byte("x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := codexHooksRoot(t.Context(), dir) // not a repository
	if err == nil {
		t.Fatal("codexHooksRoot outside a repository went ahead")
	}
	if r.claimPath() != "" || r.claimed() || r.claim() == nil {
		t.Errorf("a claim without a git directory: path %q", r.claimPath())
	}
	if err := r.unclaim(); err != nil {
		t.Error(err)
	}
	if data, err := os.ReadFile(codexClaimFile); err != nil || string(data) != "x\n" {
		t.Errorf("the working folder's %s changed: %q %v", codexClaimFile, data, err)
	}
}

// dotCodex is Codex's project folder.
const dotCodex = ".codex"

// Whatever the order of the --codex runs, every checkout that asked for
// the hook holds it: the primary's --remove leaves the hook a worktree
// asked for after the primary did.
func TestInitAgentsCodexClaimsAnyOrder(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	for _, dir := range []string{primary, linked} {
		if out, err := initAgentsIn(t, dir, "--codex"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	out, err := initAgentsIn(t, primary, "--remove")
	if err != nil || !strings.Contains(out, "still used by "+linked) {
		t.Errorf("--remove in the primary printed %q (%v)", out, err)
	}
	if !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
		t.Fatal("the primary's --remove took out the hook the worktree asked for")
	}
	if out, err := initAgentsIn(t, linked, "--remove"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("the hook is left after both removes: %v", err)
	}
}

// In a .bare layout (no primary checkout), a hook whose worktree was
// removed with git worktree remove is adopted by the next worktree's
// --codex and goes with its --remove; without that, --remove says how.
func TestInitAgentsCodexBareLayoutOrphan(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	seed, layout := filepath.Join(tmp, "seed"), filepath.Join(tmp, "layout")
	committedRepo(t, seed)
	gitAt(t, tmp, "clone", "-q", "--bare", seed, filepath.Join(layout, ".bare"))
	if err := os.WriteFile(filepath.Join(layout, ".git"), []byte("gitdir: ./.bare\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	w1, w2 := filepath.Join(layout, "w1"), filepath.Join(layout, "w2")
	gitAt(t, layout, "worktree", "add", "-q", "-b", "one", w1)
	gitAt(t, layout, "worktree", "add", "-q", "-b", "two", w2)
	if out, err := initAgentsIn(t, w1, "--codex"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	t.Chdir(layout)
	gitAt(t, layout, "worktree", "remove", "--force", w1)
	hooks := filepath.Join(layout, agentguide.CodexHooksFile)
	out, err := initAgentsIn(t, w2, "--remove", "--codex")
	if err != nil || !strings.Contains(out, "no checkout claims it") || !hasCheckEdit(t, hooks) {
		t.Errorf("--remove without a claim printed %q (%v)", out, err)
	}
	if out, err := initAgentsIn(t, w2, "--codex"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := initAgentsIn(t, w2, "--remove"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(layout, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("the orphaned hook is left: %v", err)
	}
}

// A --remove that changes nothing says so, without rewriting the record.
func TestInitAgentsRemoveTwiceChangesNothing(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	for _, dir := range []string{primary, linked} {
		if out, err := initAgentsIn(t, dir, "--codex"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	if _, err := initAgentsIn(t, primary, "--remove"); err != nil {
		t.Fatal(err)
	}
	out, err := initAgentsIn(t, primary, "--remove")
	if err != nil || strings.Contains(out, "updated") || !strings.Contains(out, "nothing to change") {
		t.Errorf("a second --remove printed %q (%v)", out, err)
	}
}

// --remove in a worktree git's layout no longer places (moved) leaves the
// file Codex reads, says so and keeps the claim: after git worktree
// repair, --remove finishes.
func TestInitAgentsRemoveInAMovedWorktree(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked, moved := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked"), filepath.Join(tmp, "moved")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	if out, err := initAgentsIn(t, linked, "--codex"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	t.Chdir(tmp)
	if err := os.Rename(linked, moved); err != nil {
		t.Fatal(err)
	}
	out, err := initAgentsIn(t, moved, "--remove")
	if err != nil || !strings.Contains(out, "didn't look at the file Codex reads in this worktree") || !strings.Contains(out, "run git worktree repair, then --remove again") {
		t.Errorf("--remove in a moved worktree printed %q (%v)", out, err)
	}
	if !hasCheckEdit(t, filepath.Join(primary, agentguide.CodexHooksFile)) {
		t.Fatal("--remove in a moved worktree changed the file Codex reads")
	}
	gitAt(t, moved, "worktree", "repair")
	if out, err := initAgentsIn(t, moved, "--remove"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("the hook is left after the repaired worktree's --remove: %v", err)
	}
}

// The primary committed the hook and a worktree claims it: every message
// of what is left says what is true and how it ends. The primary's
// --remove leaves it for the worktree and says to come back; the
// worktree's leaves it (committed) and names the primary; the primary's
// second --remove takes it out of its own file.
func TestInitAgentsRemoveOfACommittedHookSaysHowItEnds(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "p4"), filepath.Join(tmp, "w4")
	committedRepo(t, primary)
	mustRun := func(dir string, args ...string) string {
		t.Helper()
		out, err := initAgentsIn(t, dir, args...)
		if err != nil {
			t.Fatalf("init-agents %q in %s: %v\n%s", args, dir, err, out)
		}
		return out
	}
	mustRun(primary, "--codex")
	gitAt(t, primary, "add", "-A")
	gitAt(t, primary, "commit", "-q", "-m", "hooks")
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	mustRun(linked, "--codex")
	hooks := filepath.Join(primary, agentguide.CodexHooksFile)
	if out := mustRun(primary, "--remove"); !strings.Contains(out, "still used by "+linked) || !strings.Contains(out, "run init-agents --remove here again") {
		t.Errorf("the primary's first --remove printed %q", out)
	}
	if !hasCheckEdit(t, hooks) {
		t.Fatal("the primary's --remove took out the hook the worktree claims")
	}
	if out := mustRun(linked, "--remove"); !strings.Contains(out, "run entire stream init-agents --remove in "+primary+" to take it out") {
		t.Errorf("the worktree's --remove printed %q", out)
	}
	if !hasCheckEdit(t, hooks) {
		t.Fatal("the worktree's --remove took out the primary's committed hook")
	}
	mustRun(primary, "--remove")
	if hasCheckEdit(t, hooks) {
		t.Error("the primary's second --remove left the hook")
	}
}

// The file Codex reads became a hard link: the worktree's --remove says it
// left it and keeps its claim; once it is a plain file again, --remove
// finishes.
func TestInitAgentsRemoveKeepsTheClaimOnALinkedFile(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	if out, err := initAgentsIn(t, linked, "--codex"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	hooks := filepath.Join(primary, agentguide.CodexHooksFile)
	other := filepath.Join(tmp, "other.json")
	if err := os.Link(hooks, other); err != nil {
		t.Skip("no hard links here:", err)
	}
	out, err := initAgentsIn(t, linked, "--remove")
	if err != nil || !strings.Contains(out, agentguide.LeftHook+" "+hooks) {
		t.Errorf("--remove with a hard-linked file printed %q (%v)", out, err)
	}
	if !hasCheckEdit(t, hooks) {
		t.Fatal("the hook went from a hard-linked file")
	}
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	if out, err := initAgentsIn(t, linked, "--remove"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("the hook is left once the file is plain again: %v", err)
	}
}

// Only the file Codex reads keeps a worktree's claim when --remove leaves
// it: the worktree's own hooks file being a link doesn't, so once the
// primary's hook is gone, no claim says the worktree still uses it.
func TestInitAgentsClaimGoesWithTheHookCodexReads(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	if out, err := initAgentsIn(t, linked, "--codex"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	own := filepath.Join(linked, agentguide.CodexHooksFile)
	moved := filepath.Join(tmp, "hooks.json")
	if err := os.Rename(own, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, own); err != nil {
		t.Skip("no symlinks here:", err)
	}
	out, err := initAgentsIn(t, linked, "--remove")
	if err != nil || !strings.Contains(out, agentguide.LeftHook+" "+agentguide.CodexHooksFile) {
		t.Fatalf("--remove printed %q (%v)", out, err)
	}
	if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("the primary's hook is left: %v", err)
	}
	if out, err := initAgentsIn(t, primary, "--codex"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := initAgentsIn(t, primary, "--remove"); err != nil || strings.Contains(out, "still used by") {
		t.Errorf("the worktree's claim outlived the hook: %q (%v)", out, err)
	}
}

// The primary claims and has committed the hook: a worktree's --remove
// says the primary's one --remove takes it out, nothing about waiting.
func TestInitAgentsRemoveLeavesItToTheCommittingPrimary(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "p5"), filepath.Join(tmp, "w5")
	committedRepo(t, primary)
	if out, err := initAgentsIn(t, primary, codexFlag); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	gitAt(t, primary, "add", "-A")
	gitAt(t, primary, "commit", "-q", "-m", "hooks")
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	if out, err := initAgentsIn(t, linked, codexFlag); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := initAgentsIn(t, linked, "--remove")
	want := "still used by the primary checkout, which has it committed: run entire stream init-agents --remove in " + primary + " to take it out"
	if err != nil || !strings.Contains(out, want) || strings.Contains(out, "once their") {
		t.Errorf("--remove printed %q (%v), want %q", out, err, want)
	}
}

// After init-agents (with every hook, from a linked worktree, writing the
// primary's file too), the process holds nothing open in either checkout:
// both can be renamed (Windows refuses a folder a process holds open), and,
// where the system lists them, no open file is in either.
func TestInitAgentsLeavesNothingOpen(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	for _, args := range [][]string{{codexFlag, claudeFlag, opencodeFlag, piFlag}, {"--remove"}, {codexFlag}} {
		if out, err := initAgentsIn(t, linked, args...); err != nil {
			t.Fatalf("%q: %v\n%s", args, err, out)
		}
	}
	if open := openUnder(t, tmp); len(open) > 0 {
		t.Errorf("left open: %q", open)
	}
	for _, dir := range []string{linked, primary} {
		if err := os.Rename(dir, dir+"-moved"); err != nil {
			t.Errorf("rename %s: %v", dir, err)
		}
	}
}

// openUnder is the files and folders this process holds open under dir,
// where the system lists them (Linux's /proc/self/fd, lsof elsewhere);
// none where it can't tell.
func openUnder(t *testing.T, dir string) []string {
	t.Helper()
	var open []string
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		for _, e := range entries {
			if p, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name())); err == nil && strings.HasPrefix(p, dir) {
				open = append(open, p)
			}
		}
		return open
	}
	out, err := exec.CommandContext(t.Context(), "lsof", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return nil
	}
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		// The working folder (cwd) is the test's own: not what is checked.
		if len(f) > 3 && f[3] != "cwd" && strings.Contains(line, dir) {
			open = append(open, line)
		}
	}
	return open
}
