package claude

import (
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// filePath is the input field of Claude's Write, Edit and MultiEdit tools
// naming the file they edit.
const filePath = "file_path"

// editTools are Claude Code's file edit tools and the input field naming
// the file each edits. Shell commands (rm, mv, sed -i) are not edits here.
var editTools = map[string][]string{
	"Write":        {filePath},
	"Edit":         {filePath},
	"MultiEdit":    {filePath},
	"NotebookEdit": {"notebook_path"},
}

// editNaming is the edit hook of a session that ran in dir of checkout
// repo, for its transcript and its subagents': the root as given and with
// links resolved, so a path Claude wrote through either spelling is found
// in the checkout, and the resolved working folder.
//
// The working folder is left empty when it can't be resolved (removed, a
// broken link): dir as given differs between a launch and a resume, so
// sessionsource then places no relative path rather than depend on it. The
// root, the checkout git names, falls back to itself.
func editNaming(repo, dir string) *sessionsource.EditNaming {
	root, err := filepath.EvalSymlinks(repo)
	if err != nil {
		root = repo
	}
	work, err := filepath.EvalSymlinks(dir)
	if err != nil {
		work = ""
	}
	return &sessionsource.EditNaming{
		Tools: editTools,
		Root:  repo, RootResolved: root, WorkDir: work,
		Rebase: rebaseWorktree,
	}
}

// worktrees is the folder, relative to the checkout, where Claude Code puts
// its worktrees (EnterWorktree, claude --worktree, a subagent's worktree
// isolation): .claude/worktrees/<name>/ holds a checkout of the same repo.
const worktrees = ".claude/worktrees/"

// rebaseWorktree re-roots an edit in one of Claude's worktrees inside the
// checkout to the checkout's own path, so it meets the same file's edits
// elsewhere: .claude/worktrees/<name>/rest is rest, and the worktree
// folder itself is no file. Any other path is kept. It looks at the path
// only.
func rebaseWorktree(rel string) (string, bool) {
	rest, ok := strings.CutPrefix(rel, worktrees)
	if !ok {
		return rel, true
	}
	_, inside, ok := strings.Cut(rest, "/")
	if !ok || inside == "" {
		return "", false
	}
	return inside, true
}
