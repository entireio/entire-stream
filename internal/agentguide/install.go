package agentguide

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// maxInstructionBytes bounds an instruction file init-agents reads and
// writes: it never writes a file it couldn't read back.
const maxInstructionBytes = 4 << 20

// Change is one file init-agents changed: its path relative to the
// repository's root and what happened to it.
type Change struct {
	Path string
	What string // "created", "updated", "removed the block from" or "deleted"
}

// Options are what the caller knows about the checkout that the files
// don't say.
type Options struct {
	// GitLinks are the instruction files git records as symbolic links
	// (index mode 120000). With core.symlinks=false (Git for Windows'
	// default) git checks such a link out as a regular file holding the
	// link's target, so the file on disk doesn't say it is a link.
	GitLinks map[string]bool
	// Pi is set when the user asked for the Pi extension too
	// (init-agents --pi): Install also writes PiExtensionFile. Remove
	// deletes init-agents' PiExtensionFile either way.
	Pi bool
}

// target is one instruction file.
type target struct {
	name   string // AGENTS.md or CLAUDE.md
	data   string // its content now ("" when missing)
	exists bool
	mode   fs.FileMode
	// alias names the instruction file this one is under another name (a
	// link to it, a hard link of it, or a CLAUDE.md importing AGENTS.md):
	// only that one carries the block.
	alias string
	// imports is set on a CLAUDE.md that imports AGENTS.md: it carries no
	// block (one it has is taken out), but is written.
	imports bool
	// inPlace is set when the file is a hard link of the other instruction
	// file: an atomic rename would break the link, so it is rewritten in
	// place.
	inPlace bool
}

// Install writes the guide to GuideFile and the managed block to the
// repository's AGENTS.md and CLAUDE.md (creating them when missing), in the
// repository whose root is repo. It changes nothing outside its own block
// and file, and nothing at all when they are already current. Every file is
// checked before any is written, so a refusal leaves the repository as it
// was.
func Install(repo string, opts Options) ([]Change, error) {
	return apply(repo, opts, true)
}

// Remove takes the managed block out of AGENTS.md and CLAUDE.md, giving
// back what Install changed (deleting a file Install created), and deletes
// GuideFile and init-agents' own PiExtensionFile (with its folders, when
// that leaves them empty), with or without opts.Pi: after Remove nothing of
// init-agents' runs in any agent. A file there that isn't init-agents' is
// left alone.
func Remove(repo string, opts Options) ([]Change, error) {
	return apply(repo, opts, false)
}

// deleted is Change.What for a file init-agents deleted.
const deleted = "deleted"

// made is Change.What for a file init-agents wrote: "updated" when it
// existed, else "created".
func made(existed bool) string {
	if existed {
		return "updated"
	}
	return "created"
}

type fileWrite struct {
	t    *target
	data string
	del  bool
}

func apply(repo string, opts Options, install bool) ([]Change, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open repository %s: %w", repo, err)
	}
	defer root.Close()
	targets, err := readTargets(root, opts)
	if err != nil {
		return nil, err
	}
	guideDir, guideName := path.Split(GuideFile)
	guideDir = strings.TrimSuffix(guideDir, "/")
	guide, guideExists, err := readGuide(root, guideDir, guideName)
	if err != nil {
		return nil, err
	}
	writes, err := plan(targets, install)
	if err != nil {
		return nil, err
	}
	pi, err := readPi(root, !install || !opts.Pi)
	if err != nil {
		return nil, err
	}

	var changes []Change
	if install && (!guideExists || guide != Guide) {
		if err := writeGuide(root, guideDir, guideName); err != nil {
			return changes, err
		}
		changes = append(changes, Change{GuideFile, made(guideExists)})
	}
	for _, w := range writes {
		c, err := writeTarget(root, w, targets)
		if err != nil {
			return changes, err
		}
		changes = append(changes, c)
	}
	if !install && guideExists {
		if err := removeGuide(root, guideDir, guideName); err != nil {
			return changes, err
		}
		changes = append(changes, Change{GuideFile, deleted})
	}
	switch {
	case install && opts.Pi && pi != piCurrent:
		if err := writePi(root); err != nil {
			return changes, err
		}
		changes = append(changes, Change{PiExtensionFile, made(pi == piOurs)})
	case !install && pi != piNone:
		if err := removePi(root); err != nil {
			return changes, err
		}
		changes = append(changes, Change{PiExtensionFile, deleted})
	}
	return changes, nil
}

// plan works out every file's new content before anything is written.
func plan(targets []target, install bool) ([]fileWrite, error) {
	var writes []fileWrite
	for i := range targets {
		t := &targets[i]
		if t.alias != "" && !t.imports {
			continue
		}
		var next string
		del := false
		var err error
		if install && !t.imports {
			next, err = withBlock(t.data, t.exists)
		} else {
			var alone bool
			next, alone, err = withoutBlock(t.data)
			// Remove deletes a file that was the block alone (one Install
			// created), unless a link to it would be left dangling.
			del = alone && !install && !aliased(targets, t.name)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", t.name, err)
		}
		if len(next) > maxInstructionBytes {
			return nil, fmt.Errorf("%s would grow past %d bytes with the block; shorten it, then run again", t.name, maxInstructionBytes)
		}
		if next == t.data && (t.exists || !install || t.imports) && !del {
			continue
		}
		writes = append(writes, fileWrite{t, next, del})
	}
	return writes, nil
}

// readTargets reads AGENTS.md and CLAUDE.md. A link is followed only to
// the other instruction file (CLAUDE.md -> AGENTS.md, a common setup): any
// other link, inside the repository or out of it, is refused, so nothing
// is written through a link into .git or out of the checkout.
func readTargets(root *os.Root, opts Options) ([]target, error) {
	targets := make([]target, len(instructionFiles))
	infos := make([]fs.FileInfo, len(instructionFiles))
	for i, name := range instructionFiles {
		t := &targets[i]
		t.name, t.mode = name, 0o644
		info, err := root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", name, err)
		}
		var dest string
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			if dest, err = root.Readlink(name); err != nil {
				return nil, fmt.Errorf("read link %s: %w", name, err)
			}
		case !info.Mode().IsRegular():
			return nil, fmt.Errorf("%s is not a regular file", name)
		}
		if dest == "" {
			data, err := localfs.Read(root, name, maxInstructionBytes)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", name, err)
			}
			if opts.GitLinks[name] { // a link git checked out as a file
				dest = strings.TrimSpace(string(data))
			} else {
				t.data, t.exists, t.mode, infos[i] = string(data), true, info.Mode().Perm(), info
				continue
			}
		}
		other := otherInstructionFile(name)
		if path.Clean(strings.ReplaceAll(dest, `\`, "/")) != other {
			if opts.GitLinks[name] && (len(dest) > 200 || strings.ContainsAny(dest, "\n\r")) {
				// git records a link, but the file holds other text: the
				// user replaced the link with a file and hasn't committed it.
				return nil, fmt.Errorf("%s is a link in git's index but a changed file here; commit or undo the change, then run again", name)
			}
			return nil, fmt.Errorf("%s is a link to %q: refusing to write through it (only a link to %s is followed)", name, dest, other)
		}
		t.alias = other
	}
	// The other file must be real for a link to it to count.
	for i := range targets {
		if a := targets[i].alias; a != "" {
			if j := indexOf(a); targets[j].alias != "" || !targets[j].exists {
				return nil, fmt.Errorf("%s links to %s, which is not a regular file", targets[i].name, a)
			}
		}
	}
	if err := checkHardLinks(targets, infos); err != nil {
		return nil, err
	}
	// A CLAUDE.md that imports AGENTS.md reads its block from there.
	if c := &targets[indexOf("CLAUDE.md")]; c.exists && c.alias == "" && importsAgents(c.data) {
		c.alias, c.imports = "AGENTS.md", true
	}
	return targets, nil
}

// checkHardLinks treats AGENTS.md and CLAUDE.md as one file when they are
// hard links of each other, and refuses a file hard-linked to anything
// else: rewriting it would either break that link or change a file outside
// the pair.
func checkHardLinks(targets []target, infos []fs.FileInfo) error {
	pair := infos[0] != nil && infos[1] != nil && os.SameFile(infos[0], infos[1])
	for i, info := range infos {
		if info == nil {
			continue
		}
		want := uint64(1)
		if pair {
			want = 2
		}
		if n, ok := linkCount(info); ok && n > want {
			return fmt.Errorf("%s has %d hard links (to files besides AGENTS.md and CLAUDE.md): refusing to rewrite it", targets[i].name, n)
		}
	}
	if pair {
		targets[0].inPlace = true
		targets[1].alias = targets[0].name
	}
	return nil
}

// importsAgents reports whether a CLAUDE.md imports AGENTS.md: a line @AGENTS.md
// of its own, outside code blocks.
func importsAgents(s string) bool {
	lines := splitLines(s)
	var code []bool // parsed only when an import line turns up
	for i, l := range lines {
		if t := strings.TrimSpace(l.text); t != "@AGENTS.md" && t != "@./AGENTS.md" {
			continue
		}
		if code == nil {
			if tooDeep(lines) {
				return false // findBlock refuses the file
			}
			code = codeLines(s, lines)
		}
		if !code[i] {
			return true
		}
	}
	return false
}

// aliased reports whether another instruction file is name under another
// name (a link to it, or a hard link).
func aliased(targets []target, name string) bool {
	for _, t := range targets {
		if t.alias == name && !t.imports {
			return true
		}
	}
	return false
}

func indexOf(name string) int {
	for i, n := range instructionFiles {
		if n == name {
			return i
		}
	}
	return -1
}

func otherInstructionFile(name string) string {
	if name == instructionFiles[0] {
		return instructionFiles[1]
	}
	return instructionFiles[0]
}

func writeTarget(root *os.Root, w fileWrite, targets []target) (Change, error) {
	t := w.t
	names := t.name
	for _, o := range targets {
		if o.alias == t.name && !o.imports {
			names = fmt.Sprintf("%s (and %s, the same file)", names, o.name)
		}
	}
	switch {
	case w.del:
		if err := root.Remove(t.name); err != nil {
			return Change{}, fmt.Errorf("delete %s: %w", t.name, err)
		}
		return Change{names + " (it held only the block)", deleted}, nil
	case t.inPlace:
		if err := writeInPlace(root, t.name, w.data); err != nil {
			return Change{}, err
		}
	default:
		if err := localfs.WriteAtomic(root, t.name, []byte(w.data), t.mode); err != nil {
			return Change{}, err //nolint:wrapcheck // localfs names the file
		}
	}
	switch {
	case !t.exists || strings.Contains(w.data, beginMarker) || len(w.data) > len(t.data):
		return Change{names, made(t.exists)}, nil
	default:
		return Change{names, "removed the block from"}, nil
	}
}

// writeInPlace rewrites a hard-linked file without replacing it: the whole
// content first, then the length, then a sync.
func writeInPlace(root *os.Root, name, data string) error {
	f, err := root.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	_, err = f.WriteAt([]byte(data), 0)
	if err == nil {
		err = f.Truncate(int64(len(data)))
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

// readGuide reads GuideFile: its folder and the file must be real (no
// links).
func readGuide(root *os.Root, dir, name string) (string, bool, error) {
	info, err := root.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("inspect %s: %w", dir, err)
	}
	if !info.IsDir() {
		return "", false, fmt.Errorf("%s is not a real folder (a link or a file): refusing to write into it", dir)
	}
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return "", false, err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	info, err = sub.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("inspect %s: %w", GuideFile, err)
	}
	if !info.Mode().IsRegular() {
		return "", false, fmt.Errorf("%s is not a regular file: refusing to replace it", GuideFile)
	}
	data, err := localfs.Read(sub, name, maxInstructionBytes)
	if err != nil {
		return "", false, err //nolint:wrapcheck // localfs names the file
	}
	return string(data), true, nil
}

func writeGuide(root *os.Root, dir, name string) error {
	if err := root.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	return localfs.WriteAtomic(sub, name, []byte(Guide), 0o644) //nolint:wrapcheck // localfs names the file
}

func removeGuide(root *os.Root, dir, name string) error {
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	if err := sub.Remove(name); err != nil {
		return fmt.Errorf("delete %s: %w", GuideFile, err)
	}
	return nil
}
