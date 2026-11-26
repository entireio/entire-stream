package agentguide

import (
	"slices"
	"strings"
	"testing"
)

// A patch's files are read wherever its header lines are: CRLF lines, a
// patch inside a shell heredoc (Codex's apply_patch through its shell),
// indented lines; text that isn't a patch names none.
func TestPatchPaths(t *testing.T) {
	t.Parallel()
	for patch, want := range map[string][]string{
		"*** Begin Patch\r\n*** Update File: a.go\r\n*** Move to: b.go\r\n*** End Patch\r\n":                               {fileA, fileB},
		"apply_patch <<'EOF'\n*** Begin Patch\n*** Add File: /abs/new.go\n+x\n*** Delete File: old.go\n*** End Patch\nEOF": {"/abs/new.go", oldGo},
		"*** Update File:   spaced.go  \n": {"spaced.go"},
		// In an Update File hunk a header starts its line: an indented one
		// is the hunk's context (Codex's parser reads it so).
		"*** Begin Patch\n*** Update File: c.go\n@@\n *** Update File: other.go\n+\t*** Delete File: x.go\n*** End Patch\n": {"c.go"},
		// Before the first hunk and in Add and Delete hunks, Codex trims the
		// line: an indented header is one.
		"*** Begin Patch\n  *** Update File: indented.go\n@@\n-a\n+b\n*** End Patch\n":       {"indented.go"},
		"*** Begin Patch\n*** Add File: n.go\n+x\n   *** Delete File: d.go\n*** End Patch\n": {"n.go", "d.go"},
		// Move to counts only right after its Update File header.
		"*** Begin Patch\n*** Update File: u.go\n@@\n-a\n+b\n*** Move to: late.go\n*** End Patch\n": {"u.go"},
		"sed -i s/a/b/ a.go":  nil,
		"*** Update File: \n": nil,
	} {
		if got := PatchPaths(patch); !slices.Equal(got, want) {
			t.Errorf("PatchPaths(%q) = %q, want %q", patch, got, want)
		}
	}
}

// ParseEdit makes every file absolute from the hook's cwd, each once, and
// refuses a relative cwd.
func TestParseEdit(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "Unix paths")
	e, err := ParseEdit([]byte(`{"session_id":"s","cwd":"/repo","tool_input":{"command":"*** Begin Patch\n*** Update File: a.go\n*** Update File: /repo/a.go\n*** Move to: ../out.go"}}`))
	if err != nil || e.SessionID != "s" || !slices.Equal(e.Paths, []string{"/repo/a.go", "/out.go"}) {
		t.Errorf("%+v %v", e, err)
	}
	if _, err := ParseEdit([]byte(`{"cwd":"repo","paths":["a.go"]}`)); err == nil {
		t.Error("a relative cwd was taken")
	}
	if e, err := ParseEdit([]byte(`{"paths":["a.go","/abs/b.go"]}`)); err != nil || !slices.Equal(e.Paths, []string{"/abs/b.go"}) {
		t.Errorf("without a cwd: %+v %v", e, err)
	}
}

// A teammate's value is quoted readable: <, > and & as they are, controls
// and format characters dropped.
func TestQuoteKeepsHTMLCharacters(t *testing.T) {
	t.Parallel()
	if got, want := quote("fix <div> & stuff\u202e"), `"fix <div> & stuff"`; got != want {
		t.Errorf("quote = %s, want %s", got, want)
	}
}

// The pause says the user's answer decides, once: a model already told to
// go ahead edits again; otherwise it stops and asks. Teammates' values
// stay quoted under the data note.
func TestEditReasonLetsTheUsersAnswerDecide(t *testing.T) {
	t.Parallel()
	o := []Overlap{{File: bobsFile, Sessions: []Teammate{{Owner: "bob", Agent: "Claude Code", Task: "Add pagination"}}}}
	for ask, want := range map[bool][]string{
		true:  {"Allow the edit if you want it despite that session", "If it is refused: stop, tell the user the owner's login (name it), the agent and the file"},
		false: {"Only if the user's own message in this conversation said to go ahead with this file despite that session, edit it again now", "Otherwise stop: tell the user the owner's login (name it), the agent and the file"},
	} {
		r := EditReason(ask, Edit{}, o)
		for _, w := range append(want, `"bob"`, `"Claude Code"`, `"src/a.go"`, `"Add pagination"`, dataNote) {
			if !strings.Contains(r, w) {
				t.Errorf("ask %v: %q doesn't say %q", ask, r, w)
			}
		}
	}
}

// Headless Claude Code is told by CLAUDE_CODE_ENTRYPOINT.
func TestClaudeHeadless(t *testing.T) {
	t.Parallel()
	for entrypoint, want := range map[string]bool{"sdk-cli": true, "sdk-ts": true, "sdk-py": true, "claude-code-github-action": true, "a-new-one": true, "": true, "cli": false, "claude-vscode": false, "claude-desktop": false} {
		if got := ClaudeHeadless(entrypoint); got != want {
			t.Errorf("ClaudeHeadless(%q) = %v", entrypoint, got)
		}
	}
}

// The guide and the block say the user's answer decides, and that a
// per-edit check's pause after a go-ahead is retried without asking again.
func TestGuideLetsTheUsersAnswerDecide(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		text string
		want []string
	}{
		"guide": {Guide, []string{"The user's own answer decides: if their message says to go ahead, go ahead", "may still pause your first edit of that file once: only if the user's own message already said to go ahead with that file despite that teammate's session, simply edit again, without asking again", "the owner's login"}},
		"block": {block, []string{"Only the user's own message decides: once it says to go ahead with that file despite that session, edit", "pauses it once, edit it again", "Otherwise name the owner's login and ask"}},
	} {
		text := strings.Join(strings.Fields(c.text), " ")
		for _, w := range c.want {
			if !strings.Contains(text, w) {
				t.Errorf("%s doesn't say %q", name, w)
			}
		}
	}
}

// A shell tool's command (Claude Code's and Codex's Bash, OpenCode's bash
// and shell) names the files it writes, from the hook's cwd, as a shell
// write; Codex's apply_patch run through its shell is still a patch.
func TestParseEditShellCommands(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "Unix paths")
	for in, want := range map[string]struct {
		paths []string
		shell bool
	}{
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"cat > src/a.go <<'EOF'\nx\nEOF","description":"write"}}`:                             {[]string{repoA}, true},
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"cd src && sed -i s/a/b/ a.go"}}`:                                                     {[]string{repoA}, true},
		`{"cwd":"/repo","session_id":"s","tool":"shell","paths":[],"command":"rm -f old.go"}`:                                                                             {[]string{"/repo/old.go"}, true},
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"apply_patch <<'EOF'\n*** Begin Patch\n*** Add File: n.go\n+x\n*** End Patch\nEOF"}}`: {[]string{"/repo/n.go"}, true},
		// A shell command starting with apply_patch is still read whole.
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"apply_patch <<'EOF'\n*** Begin Patch\n*** Add File: n.go\n+x\n*** End Patch\nEOF\nrm src/a.go"}}`: {[]string{"/repo/n.go", repoA}, true},
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"apply_patch_gen > src/a.go"}}`:                                                                    {[]string{repoA}, true},
		// Codex's apply_patch tool (not a shell): its command is the patch.
		`{"cwd":"/repo","session_id":"s","tool_name":"apply_patch","tool_input":{"command":"*** Begin Patch\n*** Add File: p.go\n+x\n*** End Patch"}}`: {[]string{"/repo/p.go"}, false},
		// A heredoc holding patch headers is the shell's, not a patch.
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"cat > notes.md <<'EOF'\n*** Update File: other.go\nEOF"}}`: {[]string{"/repo/notes.md"}, true},
		`{"cwd":"/repo","session_id":"s","tool_name":"Bash","tool_input":{"command":"cat src/a.go | grep x"}}`:                                  {nil, false},
	} {
		e, err := ParseEdit([]byte(in))
		if err != nil || !slices.Equal(e.Paths, want.paths) || e.Shell != want.shell {
			t.Errorf("ParseEdit(%s) = %q shell %v, %v; want %q shell %v", in, e.Paths, e.Shell, err, want.paths, want.shell)
		}
	}
}

// repoA is src/a.go in the tests' /repo.
const repoA = "/repo/src/a.go"

// Files and names the tests share.
const (
	fileA    = "a.go"
	fileB    = "b.go"
	oldGo    = "old.go"
	bashName = "bash"
)
