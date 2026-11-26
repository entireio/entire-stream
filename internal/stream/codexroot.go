package stream

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/agentguide"
)

// errCodexRoot is the start of every codexHooksRoot refusal.
var errCodexRoot = errors.New("can't tell with confidence which " + agentguide.CodexHooksFile + " Codex reads in this worktree")

// codexHooksRoot is the folder whose .codex/hooks.json Codex reads in the
// checkout repo when it isn't repo's own, else "". Codex reads a linked
// worktree's project hooks from the primary checkout's file, or a .bare
// layout's root's (git clone --bare into .bare, a .git file pointing to it
// beside the worktrees), not from the worktree: the entire CLI found it
// and pins it with codex app-server's hooks/list (entireio/cli#3045); this
// follows that finding, from git's metadata, without asking Codex. A
// layout it can't place with confidence is an error, so nothing is written
// for Codex: a linked worktree of a submodule, one git's record doesn't
// match (moved), one of a repository with a separate git directory (its
// storage's folder, which Codex would read, can hold other repositories'
// storage), or a root that is the user's home. A checkout that isn't a
// linked worktree, and a linked worktree of a bare repository with no .git
// pointing to it from its folder, read their own file (dir "").
func codexHooksRoot(ctx context.Context, repo string) (codexRoot, error) {
	out, err := exec.CommandContext(ctx, "git", "-C", repo, "rev-parse", "--path-format=absolute", "--git-dir", "--git-common-dir").Output() //nolint:gosec // fixed executable and arguments; repo is git's own toplevel
	if err != nil {
		return codexRoot{}, fmt.Errorf("%w: read git's directories: %w", errCodexRoot, err)
	}
	dirs := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(dirs) != 2 {
		return codexRoot{}, fmt.Errorf("%w: git rev-parse printed %q", errCodexRoot, out)
	}
	gitDir, err1 := canonical(dirs[0])
	common, err2 := canonical(dirs[1])
	top, err3 := canonical(repo)
	if err := errors.Join(err1, err2, err3); err != nil {
		return codexRoot{}, fmt.Errorf("%w: %w", errCodexRoot, err)
	}
	r := codexRoot{gitDir: gitDir, common: common, top: top}
	if gitDir == common {
		return r, nil // not a linked worktree
	}
	refuse := func(why string) (codexRoot, error) { return r, fmt.Errorf("%w: %s", errCodexRoot, why) }
	coreWorktree := gitConfig(ctx, common, "core.worktree")
	switch {
	case isSubmodule(common, coreWorktree):
		return refuse("it is a linked worktree of a submodule")
	case coreWorktree != "":
		return refuse("its repository's git directory sets core.worktree (" + coreWorktree + ")")
	}
	if !registered(gitDir, top) {
		return refuse("git's record of this worktree (" + filepath.Join(gitDir, "gitdir") + ") names another folder; was it moved? git worktree repair puts it right")
	}
	root := filepath.Dir(common)
	switch {
	case owns(root, common):
	case !hasGitEntry(root) && !isBare(ctx, common):
		return refuse("its repository's git directory is a separate one (git init --separate-git-dir), and Codex would read " + filepath.Join(root, agentguide.CodexHooksFile) + ", beside it")
	default:
		return r, nil // a bare repository no .git points to: Codex reads the worktree's own file
	}
	if home, err := os.UserHomeDir(); err == nil {
		if h, err := canonical(home); err == nil && h == root {
			return refuse(root + " is your home folder, whose .codex is Codex's own settings")
		}
	}
	r.dir = root
	r.checkout = !isBare(ctx, common)
	return r, nil
}

// canonical is p absolute, clean and with its links resolved.
func canonical(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("make %s absolute: %w", p, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", p, err)
	}
	return resolved, nil
}

// registered reports whether git's record of a linked worktree (its git
// directory's gitdir file) names top's .git.
func registered(gitDir, top string) bool {
	data, err := os.ReadFile(filepath.Join(gitDir, "gitdir")) //nolint:gosec // git's own metadata
	if err != nil {
		return false
	}
	rec := strings.TrimSpace(string(data))
	if rec == "" {
		return false
	}
	if !filepath.IsAbs(rec) {
		rec = filepath.Join(gitDir, rec)
	}
	if filepath.Base(rec) != ".git" {
		return false
	}
	dir, err := canonical(filepath.Dir(rec))
	return err == nil && dir == top
}

// owns reports whether root's .git is common: a folder that is it (the
// primary checkout), or a file pointing to it (a .bare layout's root).
func owns(root, common string) bool {
	dotGit := filepath.Join(root, ".git")
	info, err := os.Stat(dotGit)
	switch {
	case err != nil:
		return false
	case info.IsDir():
	case info.Mode().IsRegular():
		data, err := os.ReadFile(dotGit) //nolint:gosec // a .git file, git's own pointer
		if err != nil {
			return false
		}
		target, ok := strings.CutPrefix(strings.TrimSpace(string(data)), "gitdir:")
		if !ok {
			return false
		}
		if dotGit = strings.TrimSpace(target); !filepath.IsAbs(dotGit) {
			dotGit = filepath.Join(root, dotGit)
		}
	default:
		return false
	}
	dir, err := canonical(dotGit)
	return err == nil && dir == common
}

func hasGitEntry(root string) bool {
	_, err := os.Lstat(filepath.Join(root, ".git"))
	return !errors.Is(err, fs.ErrNotExist)
}

func isBare(ctx context.Context, common string) bool {
	return gitConfig(ctx, common, "core.bare") == "true"
}

// gitConfig is key's value in the repository config in common, "" when
// unset.
func gitConfig(ctx context.Context, common, key string) string {
	out, err := exec.CommandContext(ctx, "git", "config", "--file", filepath.Join(common, "config"), key).Output() //nolint:gosec // fixed executable and arguments
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// codexRoot is where Codex reads its hooks for a checkout, and the
// checkout's git directories.
type codexRoot struct {
	// dir is the folder whose .codex/hooks.json Codex reads when it isn't
	// the checkout's own (a linked worktree's primary checkout or .bare
	// layout root), else "".
	dir string
	// checkout is set when dir is a checkout (the primary), not a .bare
	// layout's root.
	checkout bool
	// gitDir is the checkout's own git directory (per worktree, never
	// committed); common is the repository's; top is the checkout's root.
	// All three are "" when git's layout couldn't be read.
	gitDir, common, top string
}

// primary reports whether the checkout isn't a linked worktree: it reads
// its own file, which linked worktrees may read too.
func (r codexRoot) primary() bool { return r.gitDir != "" && r.gitDir == r.common }

// target is the folder whose hooks file a claim of this checkout's names:
// the file Codex reads in a linked worktree, the checkout itself in a
// primary one; "" when it has none (no claims then).
func (r codexRoot) target() string {
	switch {
	case r.gitDir == "":
		return ""
	case r.dir != "":
		return r.dir
	case r.primary():
		return r.top
	}
	return ""
}

// codexClaimFile is the file, in a checkout's own git directory (a linked
// worktree's, or the repository's for the primary checkout), saying that
// init-agents --codex run there wants check-edit's hook in the file Codex
// reads (that file's folder is its content). It is per checkout and never
// committed, so it names a local path freely. --remove touches that file
// only when no other checkout's claim still wants the hook (and, from a
// linked worktree, only with its own claim, and the hook not in the
// primary's committed tree).
const codexClaimFile = "entire-stream-codex-hooks"

// claimPath is this checkout's claim file, "" when it has none: never a
// name relative to the working folder.
func (r codexRoot) claimPath() string {
	if r.target() == "" {
		return ""
	}
	return filepath.Join(r.gitDir, codexClaimFile)
}

// readClaim is the folder a claim file names, if it is there.
func readClaim(p string) (string, bool) {
	if p == "" {
		return "", false
	}
	data, err := os.ReadFile(p) //nolint:gosec // git's own folders
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(string(data)), true
}

// claimed reports whether this checkout's claim names its target.
func (r codexRoot) claimed() bool {
	dir, ok := readClaim(r.claimPath())
	return ok && dir == r.target()
}

func (r codexRoot) writeClaim(content string) error {
	p := r.claimPath()
	if p == "" {
		return errors.New("no git directory to record the hook's claim in")
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil { //nolint:gosec // git's own folder, not shared
		return fmt.Errorf("record in %s that this checkout wants the hook: %w", p, err)
	}
	return nil
}

func (r codexRoot) claim() error { return r.writeClaim(r.target() + "\n") }

func (r codexRoot) unclaim() error {
	p := r.claimPath()
	if p == "" {
		return nil
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("delete %s: %w", p, err)
	}
	return nil
}

// isSubmodule reports whether common is a submodule's git directory: in
// its superproject's .git/modules/, or, whatever the superproject's layout,
// in a modules/ folder and naming (core.worktree) a checkout whose .git
// points back to it.
func isSubmodule(common, coreWorktree string) bool {
	slashed := filepath.ToSlash(common)
	if strings.Contains(slashed, "/.git/modules/") {
		return true
	}
	if coreWorktree == "" || !strings.Contains(slashed, "/modules/") {
		return false
	}
	if !filepath.IsAbs(coreWorktree) {
		coreWorktree = filepath.Join(common, coreWorktree)
	}
	return owns(coreWorktree, common)
}

// otherClaims are the other checkouts (their git directories) whose
// claim names this checkout's target: the linked worktrees', and the
// primary checkout's (in the repository's git directory). A worktree whose
// folder is gone (what git worktree prune would remove) doesn't count: its
// claim can't be given up any more.
func (r codexRoot) otherClaims() []string {
	target := r.target()
	if target == "" {
		return nil
	}
	dirs := []string{r.common}
	if entries, err := os.ReadDir(filepath.Join(r.common, "worktrees")); err == nil {
		for _, e := range entries {
			dirs = append(dirs, filepath.Join(r.common, "worktrees", e.Name()))
		}
	}
	var others []string
	for _, dir := range dirs {
		if dir == r.gitDir {
			continue
		}
		claimDir, ok := readClaim(filepath.Join(dir, codexClaimFile))
		if !ok || claimDir != target || (dir != r.common && !worktreeExists(dir)) {
			continue
		}
		others = append(others, dir)
	}
	return others
}

// users names the checkouts of claims (git directories) for a message:
// a linked worktree by its folder, the primary checkout as such.
func (r codexRoot) users(claims []string) string {
	var names []string
	for _, c := range claims {
		if c == r.common {
			names = append(names, "the primary checkout")
			continue
		}
		name := c
		if data, err := os.ReadFile(filepath.Join(c, "gitdir")); err == nil { //nolint:gosec // git's own metadata
			name = filepath.Dir(strings.TrimSpace(string(data)))
		}
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

// codexCommand is in every Codex hook command init-agents writes.
const codexCommand = "entire stream check-edit --agent " + agentguide.Codex

// hasHook reports whether the hooks file Codex reads (the target's) runs
// check-edit for Codex.
func (r codexRoot) hasHook() bool {
	if r.target() == "" {
		return false
	}
	data, err := os.ReadFile(filepath.Join(r.target(), agentguide.CodexHooksFile))
	return err == nil && strings.Contains(string(data), codexCommand)
}

// committed reports whether the committed tree (HEAD) of the checkout
// whose hooks file Codex reads (the primary, or this one) has check-edit's
// Codex hook: it is that checkout's, taken out only by its own --remove.
// A .bare layout's root isn't a checkout: never.
func (r codexRoot) committed(ctx context.Context) bool {
	if r.target() == "" || (r.dir != "" && !r.checkout) {
		return false
	}
	out, err := exec.CommandContext(ctx, "git", "-C", r.target(), "show", "HEAD:"+agentguide.CodexHooksFile).Output() //nolint:gosec // fixed executable and arguments
	return err == nil && strings.Contains(string(out), codexCommand)
}

// worktreeExists reports whether the folder a linked worktree's git
// directory records (its gitdir file, naming the worktree's .git) is
// still there.
func worktreeExists(gitDir string) bool {
	data, err := os.ReadFile(filepath.Join(gitDir, "gitdir")) //nolint:gosec // git's own metadata
	if err != nil {
		return true // can't tell: keep the claim
	}
	rec := strings.TrimSpace(string(data))
	if !filepath.IsAbs(rec) {
		rec = filepath.Join(gitDir, rec)
	}
	_, err = os.Stat(rec) //nolint:gosec // a path from git's own metadata, only checked to exist
	return !errors.Is(err, fs.ErrNotExist)
}
