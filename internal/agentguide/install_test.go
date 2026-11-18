package agentguide

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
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

func changed(changes []Change) []string {
	var out []string
	for _, c := range changes {
		out = append(out, c.What+" "+c.Path)
	}
	return out
}

// Install creates the guide and the instruction files, then changes nothing
// on a second run; Remove takes out exactly what Install added.
func TestInstallCreatesThenChangesNothing(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	changes, err := Install(repo)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(changed(changes), "; "), "created .entire/stream-guide.md; created AGENTS.md; created CLAUDE.md"; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
	if read(t, repo, GuideFile) != Guide {
		t.Error("the guide file isn't Guide")
	}
	for _, name := range instructionFiles {
		if got := read(t, repo, name); got != block {
			t.Errorf("%s = %q, want the block alone", name, got)
		}
	}
	if changes, err := Install(repo); err != nil || len(changes) != 0 {
		t.Errorf("second Install: %q, %v; want no changes", changed(changes), err)
	}
	changes, err = Remove(repo)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(changed(changes), "; "), "deleted AGENTS.md (it held only the block); deleted CLAUDE.md (it held only the block); deleted .entire/stream-guide.md"; got != want {
		t.Errorf("Remove changes = %q, want %q", got, want)
	}
	for _, name := range append([]string{GuideFile}, instructionFiles...) {
		if !missing(t, repo, name) {
			t.Errorf("%s is still there after Remove", name)
		}
	}
	if changes, err := Remove(repo); err != nil || len(changes) != 0 {
		t.Errorf("second Remove: %q, %v; want no changes", changed(changes), err)
	}
}

// Everything outside the block stays byte for byte (brain's block, a file
// without a final newline, CRLF lines); a stale block is replaced in place;
// Remove gives back the files as they were.
func TestInstallKeepsOtherContent(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	agents := "# Project\r\n\r\nUse tabs.\r\n\r\n" + brainBlock
	claude := "# Notes\nno final newline"
	write(t, repo, "AGENTS.md", agents)
	write(t, repo, "CLAUDE.md", claude)
	write(t, repo, ".entire/agent-guide.md", "brain's guide\n")
	if _, err := Install(repo); err != nil {
		t.Fatal(err)
	}
	if got, want := read(t, repo, "AGENTS.md"), agents+"\n"+block; got != want {
		t.Errorf("AGENTS.md = %q, want %q", got, want)
	}
	if got, want := read(t, repo, "CLAUDE.md"), claude+"\n\n"+block; got != want {
		t.Errorf("CLAUDE.md = %q, want %q", got, want)
	}
	// A stale block (an older guide's wording) is replaced where it is.
	stale := "top\n" + beginMarker + "\nold pointer\n" + endMarker + "\nbottom\n"
	write(t, repo, "AGENTS.md", stale)
	changes, err := Install(repo)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := read(t, repo, "AGENTS.md"), "top\n"+block+"bottom\n"; got != want {
		t.Errorf("updated AGENTS.md = %q, want %q", got, want)
	}
	if got := strings.Join(changed(changes), "; "); got != "updated AGENTS.md" {
		t.Errorf("changes = %q, want only AGENTS.md updated", got)
	}
	if _, err := Remove(repo); err != nil {
		t.Fatal(err)
	}
	if got := read(t, repo, "AGENTS.md"); got != "top\nbottom\n" {
		t.Errorf("AGENTS.md after Remove = %q", got)
	}
	if got := read(t, repo, "CLAUDE.md"); got != claude+"\n" {
		t.Errorf("CLAUDE.md after Remove = %q, want %q", got, claude+"\n")
	}
	if got := read(t, repo, ".entire/agent-guide.md"); got != "brain's guide\n" {
		t.Errorf("brain's guide = %q", got)
	}
}

// Markers that can't be paired are refused before anything is written.
func TestInstallRefusesBrokenMarkers(t *testing.T) {
	t.Parallel()
	for name, agents := range map[string]string{
		"begin only": "x\n" + beginMarker + "\n",
		"two blocks": block + block,
		"end before": endMarker + "\n" + beginMarker + "\n",
		"end only":   endMarker + "\n",
	} {
		repo := t.TempDir()
		write(t, repo, "AGENTS.md", agents)
		if _, err := Install(repo); err == nil {
			t.Errorf("%s: Install succeeded", name)
		}
		if read(t, repo, "AGENTS.md") != agents || !missing(t, repo, "CLAUDE.md") || !missing(t, repo, GuideFile) {
			t.Errorf("%s: Install wrote something before refusing", name)
		}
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
	changes, err := Install(repo)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(changed(changes), "; "), "created .entire/stream-guide.md; updated AGENTS.md (and CLAUDE.md, the same file)"; got != want {
		t.Errorf("changes = %q, want %q", got, want)
	}
	if got := read(t, repo, "AGENTS.md"); strings.Count(got, beginMarker) != 1 {
		t.Errorf("AGENTS.md = %q, want one block", got)
	}
	if info, err := os.Lstat(filepath.Join(repo, "CLAUDE.md")); err != nil || info.Mode()&fs.ModeSymlink == 0 {
		t.Errorf("CLAUDE.md is no longer a link: %v", err)
	}
	write(t, repo, "AGENTS.md", block) // the block alone, CLAUDE.md still linking to it
	if _, err := Remove(repo); err != nil {
		t.Fatal(err)
	}
	if missing(t, repo, "AGENTS.md") {
		t.Error("Remove deleted AGENTS.md, leaving CLAUDE.md's link dangling")
	}
}

// AGENTS.md and CLAUDE.md as hard links of one file get one block, written in place so the
// link holds.
func TestInstallWritesAHardlinkInPlace(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	write(t, repo, "AGENTS.md", "# Shared\n")
	if err := os.Link(filepath.Join(repo, "AGENTS.md"), filepath.Join(repo, "CLAUDE.md")); err != nil {
		t.Skip("no hardlinks here:", err)
	}
	if _, err := Install(repo); err != nil {
		t.Fatal(err)
	}
	agents, claude := read(t, repo, "AGENTS.md"), read(t, repo, "CLAUDE.md")
	if agents != claude || strings.Count(agents, beginMarker) != 1 {
		t.Errorf("AGENTS.md = %q, CLAUDE.md = %q; want one shared block", agents, claude)
	}
	a, errA := os.Stat(filepath.Join(repo, "AGENTS.md"))
	c, errC := os.Stat(filepath.Join(repo, "CLAUDE.md"))
	if errA != nil || errC != nil || !os.SameFile(a, c) {
		t.Error("the hardlink broke")
	}
}

// Nothing is written through any other link: one out of the repository, one
// into .git, a linked .entire folder or guide file.
func TestInstallRefusesOtherLinks(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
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
		if _, err := Install(repo); err == nil {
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

// The block points every agent at the guide file, and Claude Code imports it.
func TestBlockPointsAtTheGuide(t *testing.T) {
	t.Parallel()
	if !strings.Contains(block, "read "+GuideFile) || !strings.Contains(block, "\n@"+GuideFile+"\n") {
		t.Errorf("block = %q", block)
	}
}
