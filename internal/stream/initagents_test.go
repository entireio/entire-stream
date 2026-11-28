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

// dotCodex is Codex's project folder.
const dotCodex = ".codex"

// In a linked worktree Codex reads the primary checkout's hooks file, which
// init-agents doesn't write: --codex there writes the worktree's own file
// and says, plainly, that Codex won't run it and what to do; nothing is
// written in the primary checkout. A plain checkout gets no such note.
func TestInitAgentsCodexInALinkedWorktreeSaysSo(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	primary, linked := filepath.Join(tmp, "main"), filepath.Join(tmp, "linked")
	committedRepo(t, primary)
	gitAt(t, primary, "worktree", "add", "-q", "-b", "feature", linked)
	out, err := initAgentsIn(t, linked, codexFlag)
	if err != nil || !strings.Contains(out, "This is a linked git worktree") || !strings.Contains(out, "init-agents --codex in the primary checkout") {
		t.Errorf("--codex in a linked worktree printed %q (%v)", out, err)
	}
	if !hasCheckEdit(t, filepath.Join(linked, agentguide.CodexHooksFile)) {
		t.Error("the worktree's own file wasn't written")
	}
	if _, err := os.Stat(filepath.Join(primary, dotCodex)); !os.IsNotExist(err) {
		t.Errorf("the primary checkout was written: %v", err)
	}
	if out, err := initAgentsIn(t, primary, codexFlag); err != nil || strings.Contains(out, "linked git worktree") {
		t.Errorf("--codex in the primary printed %q (%v)", out, err)
	}
}

// After init-agents (with every hook, then --remove, then --codex), the
// process holds nothing open in the checkout: it can be renamed (Windows
// refuses a folder a process holds open), and, where the system lists
// them, no open file is in it.
func TestInitAgentsLeavesNothingOpen(t *testing.T) {
	tmp := realDir(t, t.TempDir())
	repo := filepath.Join(tmp, "repo")
	committedRepo(t, repo)
	for _, args := range [][]string{{codexFlag, claudeFlag, opencodeFlag, piFlag}, {"--remove"}, {codexFlag}} {
		if out, err := initAgentsIn(t, repo, args...); err != nil {
			t.Fatalf("%q: %v\n%s", args, err, out)
		}
	}
	if open := openUnder(t, tmp); len(open) > 0 {
		t.Errorf("left open: %q", open)
	}
	if err := os.Rename(repo, repo+"-moved"); err != nil {
		t.Errorf("rename %s: %v", repo, err)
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
