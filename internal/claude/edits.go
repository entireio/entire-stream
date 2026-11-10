package claude

import (
	"path/filepath"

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
// repo, for its transcript and its subagents': both folders as given and
// with links resolved, so a path Claude wrote through either spelling is
// found in the checkout.
//
// The resolved working folder is left empty when it can't be resolved
// (removed, a broken link): dir as given differs between a launch and a
// resume, so sessionsource then places no relative path rather than depend
// on it. The root, the checkout git names, falls back to itself.
func editNaming(repo, dir string) *sessionsource.EditNaming {
	root, err := filepath.EvalSymlinks(repo)
	if err != nil {
		root = repo
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		resolved = ""
	}
	return &sessionsource.EditNaming{
		Tools: editTools,
		Root:  repo, RootResolved: root,
		Dir: dir, DirResolved: resolved,
	}
}
