package opencode

import (
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// filePath is the input field of OpenCode's edit, write and multiedit
// tools naming the file they change: absolute in OpenCode 1, and made
// absolute from OpenCode 2's `path` when the CLI reads its export.
const filePath = "filePath"

// editTools are OpenCode's file edit tools whose input names the file.
// Shell commands (rm, mv, sed -i) are not edits here.
var editTools = map[string][]string{
	"edit":      {filePath},
	"write":     {filePath},
	"multiedit": {filePath},
}

// patchTools are OpenCode's patch tools: apply_patch (OpenCode 1's, for
// GPT models, and OpenCode 2's patch, as the CLI names it) and OpenCode
// 1's older patch. Their input is patchText, a patch naming each file it
// adds, updates, deletes or moves to (patchPaths).
var patchTools = map[string]func(json.RawMessage) []string{
	"apply_patch": patchPaths,
	"patch":       patchPaths,
}

// The headers of a patch's file sections (OpenCode's apply_patch format,
// Codex's): the path follows on the same line, relative to the session's
// folder or absolute.
var patchHeaders = []string{"*** Add File: ", "*** Update File: ", "*** Delete File: ", "*** Move to: "}

// patchPaths is the paths a patch tool's input names: each file section's
// path and, for a move, the path it moved to, in order.
func patchPaths(input json.RawMessage) []string {
	var in struct {
		PatchText string `json:"patchText"`
	}
	if json.Unmarshal(input, &in) != nil {
		return nil
	}
	var paths []string
	for line := range strings.Lines(in.PatchText) {
		line = strings.TrimRight(line, "\r\n")
		for _, h := range patchHeaders {
			if p, ok := strings.CutPrefix(line, h); ok {
				if p = strings.TrimSpace(p); p != "" {
					paths = append(paths, p)
				}
				break
			}
		}
	}
	return paths
}

// editNaming is the edit hook of a session that ran in dir, in checkout
// repo: the root as given and with links resolved, and the working folder
// (which a patch's relative paths are joined to) resolved, as OpenCode
// records it, so a launch and an attach give the same events. The working
// folder is left empty when it can't be resolved (removed, a broken link):
// sessionsource then places no relative path rather than depend on how it
// is spelled.
func editNaming(repo, dir string) *sessionsource.EditNaming {
	root, err := filepath.EvalSymlinks(repo)
	if err != nil {
		root = repo
	}
	work := ""
	if dir != "" {
		if work, err = filepath.EvalSymlinks(dir); err != nil {
			work = ""
		}
	}
	return &sessionsource.EditNaming{
		Tools: editTools, ToolPaths: patchTools,
		Root: repo, RootResolved: root, WorkDir: work,
	}
}
