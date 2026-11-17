package codex

import (
	"encoding/json"
	"path/filepath"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// fileChangeTool is the tool use the CLI's transcript library maps a Codex
// file change item (apply_patch) to: its input lists each changed file as
// {"path", "kind", "move_path", "diff"}. Shell commands (rm, mv, sed -i)
// are not edits here.
const fileChangeTool = "FileChange"

// fileChangePaths is the paths a FileChange input names: each change's
// path and, for a move, the path it moved to.
func fileChangePaths(input json.RawMessage) []string {
	var in struct {
		Changes []struct {
			Path     string `json:"path"`
			MovePath string `json:"move_path"`
		} `json:"changes"`
	}
	if json.Unmarshal(input, &in) != nil {
		return nil
	}
	var paths []string
	for _, c := range in.Changes {
		paths = append(paths, c.Path)
		if c.MovePath != "" {
			paths = append(paths, c.MovePath)
		}
	}
	return paths
}

// editNaming is the edit hook of a session whose session_meta names cwd,
// in checkout repo: the root as given and with links resolved, and the
// working folder resolved. cwd is the rollout's, so a launch, a resume and
// an attach give the same events. The working folder is left empty when
// it can't be resolved (removed, a broken link): sessionsource then places
// no relative path rather than depend on how it is spelled.
func editNaming(repo, cwd string) *sessionsource.EditNaming {
	root, err := filepath.EvalSymlinks(repo)
	if err != nil {
		root = repo
	}
	work := ""
	if cwd != "" {
		if work, err = filepath.EvalSymlinks(cwd); err != nil {
			work = ""
		}
	}
	return &sessionsource.EditNaming{
		ToolPaths: map[string]func(json.RawMessage) []string{fileChangeTool: fileChangePaths},
		Root:      repo, RootResolved: root, WorkDir: work,
	}
}
