package agentguide

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// brainBlock is brain's pointer block, as entire brain init-agents writes it:
// init-agents leaves it as it is.
const brainBlock = "<!-- entire-agent:begin -->\nRead .entire/agent-guide.md for this repository's workflow, source inspection, and verification guidance.\n@.entire/agent-guide.md\n<!-- entire-agent:end -->\n"

func write(t *testing.T, repo, name, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(filepath.Join(repo, name)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, name), []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, repo, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repo, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func missing(t *testing.T, repo, name string) bool {
	t.Helper()
	_, err := os.Lstat(filepath.Join(repo, name))
	return errors.Is(err, fs.ErrNotExist)
}

func changed(changes []Change) string {
	var out []string
	for _, c := range changes {
		out = append(out, c.What+" "+c.Path)
	}
	return strings.Join(out, "; ")
}

// Install creates the guide and the instruction files, then changes nothing
// on a second run; Remove takes out exactly what Install added. The block's
// import names the guide file, which holds the guide.
func TestInstallCreatesThenChangesNothing(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	changes, err := Install(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := changed(changes), "created .entire/stream-guide.md; created AGENTS.md; created CLAUDE.md"; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
	var imported string
	for _, l := range strings.Split(read(t, repo, "CLAUDE.md"), "\n") {
		if strings.HasPrefix(l, "@") {
			imported = strings.TrimPrefix(l, "@")
		}
	}
	if imported == "" || read(t, repo, filepath.FromSlash(imported)) != Guide {
		t.Errorf("CLAUDE.md imports %q, which doesn't hold the guide", imported)
	}
	if read(t, repo, "AGENTS.md") != read(t, repo, "CLAUDE.md") {
		t.Error("AGENTS.md and CLAUDE.md got different blocks")
	}
	// The block carries both checks itself: an agent that reads AGENTS.md
	// but doesn't open the file it points to still gets them.
	for _, check := range []string{"entire stream list --live --json", "entire stream list --live --touching"} {
		if !strings.Contains(read(t, repo, "AGENTS.md"), check) || !strings.Contains(Guide, check) {
			t.Errorf("the block or the guide doesn't say %q", check)
		}
	}
	if changes, err := Install(repo, Options{}); err != nil || len(changes) != 0 {
		t.Errorf("second Install: %q, %v; want no changes", changed(changes), err)
	}
	changes, err = Remove(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := changed(changes), "deleted AGENTS.md (it held only the block); deleted CLAUDE.md (it held only the block); deleted .entire/stream-guide.md"; got != want {
		t.Errorf("Remove changes = %q, want %q", got, want)
	}
	for _, name := range append([]string{GuideFile}, instructionFiles...) {
		if !missing(t, repo, name) {
			t.Errorf("%s is still there after Remove", name)
		}
	}
	if changes, err := Remove(repo, Options{}); err != nil || len(changes) != 0 {
		t.Errorf("second Remove: %q, %v; want no changes", changed(changes), err)
	}
}

// Remove gives every file back exactly as it was: brain's block and CRLF
// lines (the block gets CRLF too), a file without a final newline, an empty
// file (kept, not deleted).
func TestRemoveGivesTheFilesBack(t *testing.T) {
	t.Parallel()
	for name, before := range map[string]string{
		"brain's block, CRLF": "# Project\r\n\r\nUse tabs.\r\n\r\n" + strings.ReplaceAll(brainBlock, "\n", "\r\n"),
		"no final newline":    "# Notes\nno final newline",
		"empty":               "",
		"final newline":       "# Notes\n",
	} {
		repo := t.TempDir()
		write(t, repo, "AGENTS.md", before)
		if _, err := Install(repo, Options{}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := read(t, repo, "AGENTS.md")
		if !strings.HasPrefix(got, before) || strings.Count(got, beginMarker) != 1 {
			t.Errorf("%s: installed AGENTS.md = %q", name, got)
		}
		if strings.Contains(before, "\r\n") && strings.Count(got, "\r\n") != strings.Count(got, "\n") {
			t.Errorf("%s: the block's lines don't end like the file's: %q", name, got)
		}
		if _, err := Remove(repo, Options{}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if missing(t, repo, "AGENTS.md") {
			t.Errorf("%s: Remove deleted a file the user had", name)
		} else if got := read(t, repo, "AGENTS.md"); got != before {
			t.Errorf("%s: AGENTS.md after Remove = %q, want %q", name, got, before)
		}
	}
}

// A stale block (an older guide's wording) is replaced where it is, and
// Remove takes out only its lines.
func TestInstallReplacesAStaleBlockInPlace(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, "AGENTS.md", "top\n  "+beginMarker+"\nold pointer\n"+endMarker+"  \r\nbottom\n")
	write(t, repo, "CLAUDE.md", block)
	write(t, repo, GuideFile, Guide)
	changes, err := Install(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := read(t, repo, "AGENTS.md"), "top\n"+block+"bottom\n"; got != want {
		t.Errorf("AGENTS.md = %q, want %q", got, want)
	}
	if got := changed(changes); got != "updated AGENTS.md" {
		t.Errorf("changes = %q, want only AGENTS.md updated", got)
	}
	if _, err := Remove(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, "AGENTS.md"); got != "top\nbottom\n" {
		t.Errorf("AGENTS.md after Remove = %q", got)
	}
}

// A marker that isn't a line of its own outside code blocks, or markers that
// don't pair, are refused by Install and Remove alike, before anything is
// written: quoted in prose, the user's text between them must survive.
func TestMarkersOnlyAsLinesOfTheirOwn(t *testing.T) {
	t.Parallel()
	for name, agents := range map[string]string{
		"quoted in prose": "It writes between `" + beginMarker + "` and\n`" + endMarker + "`.\nKeep this.\n",
		"one line":        "x " + beginMarker + " y " + endMarker + "\n",
		"in a code block": "```\n" + block + "```\n",
		"in a ~~~ block":  "~~~md\n" + beginMarker + "\n~~~\n",
		"begin only":      "x\n" + beginMarker + "\n",
		"two blocks":      block + block,
		"end before":      endMarker + "\n" + beginMarker + "\n",
		"end only":        endMarker + "\n",
	} {
		for _, run := range []func(string, Options) ([]Change, error){Install, Remove} {
			repo := t.TempDir()
			write(t, repo, "AGENTS.md", agents)
			write(t, repo, GuideFile, Guide)
			if _, err := run(repo, Options{}); err == nil {
				t.Errorf("%s: succeeded", name)
			}
			if read(t, repo, "AGENTS.md") != agents || !missing(t, repo, "CLAUDE.md") || read(t, repo, GuideFile) != Guide {
				t.Errorf("%s: wrote something before refusing", name)
			}
		}
	}
	// A code block that only mentions the begin marker's name is fine.
	repo := t.TempDir()
	write(t, repo, "AGENTS.md", "```\nentire-stream:begin\n```\n")
	if _, err := Install(repo, Options{}); err != nil {
		t.Error(err)
	}
}

// A file that ends inside a code block (a fence never closed) is refused:
// the block added at its end would be code, not instructions, and a second
// run or --remove would then find its markers inside a code block.
func TestInstallRefusesAnOpenCodeBlockAtTheEnd(t *testing.T) {
	t.Parallel()
	for name, agents := range map[string]string{
		"backticks": "# Notes\n\n```sh\nmake test\n",
		"tildes":    "~~~~\nx\n~~~\n",
		// The list item ends at "make" (not indented), so the fence at
		// column 0 opens a new block that runs to the end.
		"list item ended":    "- ```sh\nmake\n```\n",
		"numbered, ended":    "1. ```sh\nmake\n```\n",
		"item ended later":   "- ```sh\n  make\n```\n",
		"nested item ended":  "- a\n  - ```\n    x\n  ```\n```\n",
		"continuation fence": "- item\n  ```\n  code\n```\n",
		"lazy line":          "- para\n  ```\nlazy\n```\n",
		"no interrupt":       "text\n2. ```\n   ```\n",
		"after a comment":    "<!--\n```\n-->\n```\n",
	} {
		repo := t.TempDir()
		write(t, repo, "AGENTS.md", agents)
		_, err := Install(repo, Options{})
		if err == nil || !strings.Contains(err.Error(), "close the fence") {
			t.Errorf("%s: err = %v, want a refusal", name, err)
		}
		if read(t, repo, "AGENTS.md") != agents || !missing(t, repo, "CLAUDE.md") || !missing(t, repo, GuideFile) {
			t.Errorf("%s: wrote something before refusing", name)
		}
	}
	// Closed (also in a list item, or no fence at all: inline code), the
	// file takes the block, and Remove gives it back.
	for _, closed := range []string{
		"# Notes\n\n```sh\nmake test\n```\n",
		"- ```sh\n  make\n  ```\n",
		"1. ```sh\n   make\n   ```\n",
		"Run ```js``` here.\n```js```\n",
		"- a\n  - ```\n    x\n    ```\n- b\n",
		"- ```\n  unclosed in an item\n\nback at the top\n",
	} {
		repo := t.TempDir()
		write(t, repo, "AGENTS.md", closed)
		if _, err := Install(repo, Options{}); err != nil {
			t.Fatalf("%q: %v", closed, err)
		}
		if _, err := Install(repo, Options{}); err != nil {
			t.Fatalf("%q, again: %v", closed, err)
		}
		if _, err := Remove(repo, Options{}); err != nil {
			t.Fatalf("%q: %v", closed, err)
		}
		if read(t, repo, "AGENTS.md") != closed {
			t.Errorf("%q: Remove didn't give AGENTS.md back", closed)
		}
	}
}

// A file nesting quotes or lists past maxNesting is refused before it is
// parsed (CommonMark's container parsing slows with the depth), and quickly;
// inline syntax isn't parsed at all, so a line of "[a](" costs nothing.
func TestInstallRefusesDeepNestingQuickly(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		agents  string
		refused bool
	}{
		"quotes":      {strings.Repeat(">", 1<<18) + "\n", true},
		"lists":       {strings.Repeat("- ", 1<<15) + "x\n", true},
		"just enough": {strings.Repeat("> ", maxNesting) + "x\n", false},
		"links":       {strings.Repeat("[a](", 1<<16) + "\n", false},
	} {
		repo := t.TempDir()
		write(t, repo, "AGENTS.md", c.agents)
		start := time.Now()
		_, err := Install(repo, Options{})
		// Each takes milliseconds; unguarded, the hostile ones took 18 s
		// and more. 10 s leaves room for a loaded CI runner under -race
		// (2.6 s seen for "just enough").
		if took := time.Since(start); took > 10*time.Second {
			t.Errorf("%s: took %v", name, took)
		}
		if refused := err != nil && strings.Contains(err.Error(), "nests more than"); refused != c.refused {
			t.Errorf("%s: err = %v, want refused %v", name, err, c.refused)
		}
	}
}

// A file the block would push past the read limit is refused, so
// init-agents never writes one it can't read back (and --remove).
func TestInstallRefusesToGrowPastTheLimit(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	big := strings.Repeat("x", maxInstructionBytes-10) + "\n"
	write(t, repo, "AGENTS.md", big)
	if _, err := Install(repo, Options{}); err == nil || !strings.Contains(err.Error(), "would grow past") {
		t.Errorf("Install: err = %v", err)
	}
	if read(t, repo, "AGENTS.md") != big || !missing(t, repo, "CLAUDE.md") {
		t.Error("Install wrote before refusing")
	}
}

// CLAUDE.md as a link to AGENTS.md is one file: one block, written once,
// the link kept; Remove keeps a linked-to file rather than leave the link
// dangling.
func TestInstallFollowsALinkToTheOtherFile(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, "AGENTS.md", "# Shared\n")
	if err := os.Symlink("AGENTS.md", filepath.Join(repo, "CLAUDE.md")); err != nil {
		t.Skip("no symlinks here:", err)
	}
	changes, err := Install(repo, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := changed(changes), "created .entire/stream-guide.md; updated AGENTS.md (and CLAUDE.md, the same file)"; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
	if got := read(t, repo, "AGENTS.md"); strings.Count(got, beginMarker) != 1 {
		t.Errorf("AGENTS.md = %q, want one block", got)
	}
	if info, err := os.Lstat(filepath.Join(repo, "CLAUDE.md")); err != nil || info.Mode()&fs.ModeSymlink == 0 {
		t.Errorf("CLAUDE.md is no longer a link: %v", err)
	}
	write(t, repo, "AGENTS.md", block) // the block alone, CLAUDE.md still linking to it
	if _, err := Remove(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if missing(t, repo, "AGENTS.md") {
		t.Error("Remove deleted AGENTS.md, leaving CLAUDE.md's link dangling")
	}
}

// A link git checked out as a regular file (core.symlinks=false: the file
// holds the target's name) is a link too: no block appended to it, which
// would turn it into a regular file for everyone once committed.
func TestInstallKeepsALinkGitCheckedOutAsAFile(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, "AGENTS.md", "# Shared\n")
	write(t, repo, "CLAUDE.md", "AGENTS.md")
	links := Options{GitLinks: map[string]bool{"CLAUDE.md": true}}
	if _, err := Install(repo, links); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, "CLAUDE.md"); got != "AGENTS.md" {
		t.Errorf("CLAUDE.md = %q, want the link's target untouched", got)
	}
	if got := read(t, repo, "AGENTS.md"); strings.Count(got, beginMarker) != 1 {
		t.Errorf("AGENTS.md = %q, want the block", got)
	}
	// A link git records to anything else is refused.
	write(t, repo, "CLAUDE.md", "docs/claude.md")
	if _, err := Install(repo, links); err == nil {
		t.Error("Install wrote with CLAUDE.md a link elsewhere")
	}
	// A link git records that the user has replaced with a file of their
	// own (not committed yet) is refused with that said, not its text.
	write(t, repo, "CLAUDE.md", "# Claude\n\nOur own notes.\n")
	if _, err := Install(repo, links); err == nil || !strings.Contains(err.Error(), "changed file") || strings.Contains(err.Error(), "Our own notes") {
		t.Errorf("err = %v, want the changed link named, without its text", err)
	}
}

// A CLAUDE.md that imports AGENTS.md gets no block of its own (the import
// brings AGENTS.md's), and loses one an earlier install put there.
func TestInstallLeavesAClaudeMdImportingAgentsMd(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	claude := "# Claude\n\n@AGENTS.md\n"
	write(t, repo, "CLAUDE.md", claude)
	if _, err := Install(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, "CLAUDE.md"); got != claude {
		t.Errorf("CLAUDE.md = %q, want it as it was", got)
	}
	if got := read(t, repo, "AGENTS.md"); got != block {
		t.Errorf("AGENTS.md = %q, want the block", got)
	}
	write(t, repo, "CLAUDE.md", claude+"\n"+block)
	if _, err := Install(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, "CLAUDE.md"); got != claude {
		t.Errorf("CLAUDE.md = %q, want its own block taken out", got)
	}
	// An import inside a code block is not one.
	repo = t.TempDir()
	write(t, repo, "CLAUDE.md", "```\n@AGENTS.md\n```\n")
	if _, err := Install(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, "CLAUDE.md"); strings.Count(got, beginMarker) != 1 {
		t.Errorf("CLAUDE.md = %q, want the block", got)
	}
}

// AGENTS.md and CLAUDE.md as hard links of one file get one block, written
// in place so the link holds; a hard link to a file outside the pair is
// refused rather than broken or changed.
func TestInstallAndHardLinks(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "link counts aren't in Windows' FileInfo")
	repo := t.TempDir()
	write(t, repo, "AGENTS.md", "# Shared\n")
	if err := os.Link(filepath.Join(repo, "AGENTS.md"), filepath.Join(repo, "CLAUDE.md")); err != nil {
		t.Skip("no hard links here:", err)
	}
	if _, err := Install(repo, Options{}); err != nil {
		t.Fatal(err)
	}
	agents, claude := read(t, repo, "AGENTS.md"), read(t, repo, "CLAUDE.md")
	if agents != claude || strings.Count(agents, beginMarker) != 1 {
		t.Errorf("AGENTS.md = %q, CLAUDE.md = %q; want one shared block", agents, claude)
	}
	a, errA := os.Stat(filepath.Join(repo, "AGENTS.md"))
	c, errC := os.Stat(filepath.Join(repo, "CLAUDE.md"))
	if errA != nil || errC != nil || !os.SameFile(a, c) {
		t.Error("the hard link broke")
	}

	repo = t.TempDir()
	outside := filepath.Join(t.TempDir(), "notes.md")
	write(t, filepath.Dir(outside), "notes.md", "outside\n")
	if err := os.Link(outside, filepath.Join(repo, "AGENTS.md")); err != nil {
		t.Skip("no hard links across folders here:", err)
	}
	if _, err := Install(repo, Options{}); err == nil || !strings.Contains(err.Error(), "hard links") {
		t.Errorf("Install: err = %v, want a refusal", err)
	}
	if read(t, filepath.Dir(outside), "notes.md") != "outside\n" {
		t.Error("Install changed a file outside the repository")
	}
}

// Nothing is written through any other link: one out of the repository, one
// into .git, a linked .entire folder or guide file.
func TestInstallRefusesOtherLinks(t *testing.T) {
	t.Parallel()
	skipOnWindows(t, "symlinks need privileges on Windows")
	outside := filepath.Join(t.TempDir(), "outside.md")
	write(t, filepath.Dir(outside), "outside.md", "outside\n")
	cases := map[string]func(repo string) error{
		"CLAUDE.md out of the repo": func(repo string) error {
			return os.Symlink(outside, filepath.Join(repo, "CLAUDE.md"))
		},
		"AGENTS.md into .git": func(repo string) error {
			write(t, repo, ".git/config", "[core]\n")
			return os.Symlink(".git/config", filepath.Join(repo, "AGENTS.md"))
		},
		".entire a link": func(repo string) error {
			return os.Symlink(filepath.Dir(outside), filepath.Join(repo, ".entire"))
		},
		"guide file a link": func(repo string) error {
			write(t, repo, ".entire/x", "")
			return os.Symlink(outside, filepath.Join(repo, GuideFile))
		},
	}
	for name, setup := range cases {
		repo := t.TempDir()
		if err := setup(repo); err != nil {
			t.Fatal(err)
		}
		if _, err := Install(repo, Options{}); err == nil {
			t.Errorf("%s: Install succeeded", name)
		}
		if read(t, filepath.Dir(outside), "outside.md") != "outside\n" {
			t.Fatalf("%s: wrote through the link", name)
		}
		if _, err := os.Stat(filepath.Join(repo, ".git/config")); err == nil && read(t, repo, ".git/config") != "[core]\n" {
			t.Fatalf("%s: wrote into .git", name)
		}
	}
}
