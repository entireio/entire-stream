package pi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// formatEdits is the stream format's tag (Transcript.FormatTag) of a Pi
// session whose edits are sent as files.edited. A stream recorded before
// (no tag) starts again once from seq 1: resumed, its later events would
// otherwise be renumbered.
const formatEdits = "pi/2"

// editTools are Pi's built-in file edit tools, as the CLI's Pi adapter
// names them in tool_use blocks (Pi's edit and write, title-cased). Each
// names the file it edits in its "path" argument. Pi's bash tool (rm, mv,
// sed -i) and tools extensions add under other names are not edits here.
// The adapter goes by name only, so an extension that replaces edit or
// write (Pi's ssh.ts example, editing on a remote machine) is counted, its
// paths taken as the checkout's: the session file can't tell them apart.
var editTools = []string{"Edit", "Write"}

// unicodeSpaces are the characters Pi's expandPath turns into a plain
// space before resolving a path (path-utils.js, UNICODE_SPACES).
var unicodeSpaces = strings.NewReplacer(
	" ", " ",
	" ", " ", " ", " ", " ", " ", " ", " ", " ", " ",
	" ", " ", " ", " ", " ", " ", " ", " ", " ", " ", " ", " ",
	" ", " ", " ", " ", "　", " ",
)

// toolPaths returns the ToolPaths function of Pi's edit tools, for a user
// whose home folder is home: the "path" argument as Pi's resolveToCwd reads
// it before joining it to its working folder (a leading "@" dropped, Unicode
// spaces made plain, "~" and "~/" the home folder). A path starting with "~"
// is none without a home folder, rather than a relative "~" folder.
func toolPaths(home string) func(json.RawMessage) []string {
	return func(input json.RawMessage) []string {
		var in struct {
			Path string `json:"path"`
		}
		if json.Unmarshal(input, &in) != nil {
			return nil
		}
		p := unicodeSpaces.Replace(strings.TrimPrefix(in.Path, "@"))
		if p == "~" || strings.HasPrefix(p, "~/") {
			if home == "" {
				return nil
			}
			p = home + p[1:]
		}
		if p == "" {
			return nil
		}
		return []string{p}
	}
}

// editNaming is the edit hook of a session whose header names cwd, in
// checkout repo: the root as given and with links resolved, and the working
// folder resolved. cwd is the header's, so a launch, a resume and an attach
// give the same events. The working folder is left empty when it can't be
// resolved (removed, a broken link): sessionsource then places no relative
// path rather than depend on how it is spelled.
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
	// Pi's os.homedir() is $HOME, as is os.UserHomeDir's on Unix.
	home, err := os.UserHomeDir()
	if err != nil {
		home = ""
	}
	paths := toolPaths(home)
	tools := make(map[string]func(json.RawMessage) []string, len(editTools))
	for _, t := range editTools {
		tools[t] = paths
	}
	return &sessionsource.EditNaming{
		ToolPaths: tools,
		Root:      repo, RootResolved: root, WorkDir: work,
	}
}
