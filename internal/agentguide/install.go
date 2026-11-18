package agentguide

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// maxInstructionBytes bounds an instruction file init-agents reads.
const maxInstructionBytes = 4 << 20

// Change is one file init-agents changed (or would have, for Install's and
// Remove's reports): its path relative to the repository's root and what
// happened to it.
type Change struct {
	Path string
	What string // "created", "updated", "removed the block from" or "deleted"
}

// target is one instruction file and what it should hold.
type target struct {
	name   string // AGENTS.md or CLAUDE.md
	data   []byte // its content now (nil when missing)
	exists bool
	mode   fs.FileMode
	// inPlace is set when the file is a hard link of the other instruction
	// file: an atomic rename would break the link, so it is rewritten in
	// place.
	inPlace bool
	// alias names the instruction file this one is a link to (CLAUDE.md
	// linked to AGENTS.md): only that one is written.
	alias string
}

// Install writes the guide to GuideFile and the managed block to the
// repository's AGENTS.md and CLAUDE.md (creating them when missing), in the
// repository whose root is repo. It changes nothing outside its own block
// and file, and nothing at all when they are already current. Every file is
// checked before any is written, so a refusal leaves the repository as it
// was.
func Install(repo string) ([]Change, error) {
	return apply(repo, true)
}

// Remove takes the managed block out of AGENTS.md and CLAUDE.md (deleting
// a file the block was all of) and deletes GuideFile.
func Remove(repo string) ([]Change, error) {
	return apply(repo, false)
}

func apply(repo string, install bool) ([]Change, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open repository %s: %w", repo, err)
	}
	defer root.Close()
	targets, err := readTargets(root)
	if err != nil {
		return nil, err
	}
	guideDir, guideName := path.Split(GuideFile)
	guideDir = strings.TrimSuffix(guideDir, "/")
	guide, guideExists, err := readGuide(root, guideDir, guideName)
	if err != nil {
		return nil, err
	}

	type write struct {
		t    *target
		data []byte // nil deletes the file
	}
	var writes []write
	for i := range targets {
		t := &targets[i]
		if t.alias != "" {
			continue
		}
		next, err := withBlock(t.data, install)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", t.name, err)
		}
		switch {
		case bytes.Equal(next, t.data) && (t.exists || !install):
		case !install && len(bytes.TrimSpace(next)) == 0 && !aliased(targets, t.name):
			// A file that held only the block goes, unless a link to it
			// would be left dangling.
			writes = append(writes, write{t, nil})
		default:
			writes = append(writes, write{t, next})
		}
	}

	var changes []Change
	if install && (!guideExists || guide != Guide) {
		if err := writeGuide(root, guideDir, guideName); err != nil {
			return changes, err
		}
		changes = append(changes, Change{GuideFile, map[bool]string{true: "updated", false: "created"}[guideExists]})
	}
	for _, w := range writes {
		c, err := writeTarget(root, w.t, w.data, targets)
		if err != nil {
			return changes, err
		}
		changes = append(changes, c)
	}
	if !install && guideExists {
		if err := removeGuide(root, guideDir, guideName); err != nil {
			return changes, err
		}
		changes = append(changes, Change{GuideFile, "deleted"})
	}
	return changes, nil
}

// readTargets reads AGENTS.md and CLAUDE.md. A symlink is followed only to
// the other instruction file (CLAUDE.md -> AGENTS.md, a common setup): any
// other link, inside the repository or out of it, is refused, so nothing
// is written through a link into .git or out of the checkout.
func readTargets(root *os.Root) ([]target, error) {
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
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			dest, err := root.Readlink(name)
			if err != nil {
				return nil, fmt.Errorf("read link %s: %w", name, err)
			}
			other := otherInstructionFile(name)
			if path.Clean(strings.ReplaceAll(dest, `\`, "/")) != other {
				return nil, fmt.Errorf("%s is a link to %s: refusing to write through it (only a link to %s is followed)", name, dest, other)
			}
			t.alias = other
			continue
		case !info.Mode().IsRegular():
			return nil, fmt.Errorf("%s is not a regular file", name)
		}
		data, err := localfs.Read(root, name, maxInstructionBytes)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		t.data, t.exists, t.mode, infos[i] = data, true, info.Mode().Perm(), info
	}
	// The other file must be real for a link to it to count.
	for i := range targets {
		if a := targets[i].alias; a != "" {
			if j := indexOf(a); targets[j].alias != "" || !targets[j].exists {
				return nil, fmt.Errorf("%s links to %s, which is not a regular file", targets[i].name, a)
			}
		}
	}
	// Hard links: one file under two names.
	if infos[0] != nil && infos[1] != nil && os.SameFile(infos[0], infos[1]) {
		targets[0].inPlace = true
		targets[1].alias = targets[0].name
	}
	return targets, nil
}

// aliased reports whether another instruction file is name under another
// name (a link to it, or a hardlink).
func aliased(targets []target, name string) bool {
	for _, t := range targets {
		if t.alias == name {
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

// withBlock returns data with the managed block current (install) or gone.
// It refuses markers it can't pair, rather than guess where the block ends.
func withBlock(data []byte, install bool) ([]byte, error) {
	s := string(data)
	begin, end := strings.Count(s, beginMarker), strings.Count(s, endMarker)
	switch {
	case begin == 0 && end == 0:
		if !install {
			return data, nil
		}
		if s != "" && !strings.HasSuffix(s, "\n") {
			s += "\n"
		}
		if s != "" {
			s += "\n"
		}
		return []byte(s + block), nil
	case begin != 1 || end != 1:
		return nil, fmt.Errorf("found %d %s and %d %s markers; fix them by hand (one of each), then run again", begin, beginMarker, end, endMarker)
	}
	i, j := strings.Index(s, beginMarker), strings.Index(s, endMarker)
	if j < i {
		return nil, fmt.Errorf("%s comes before %s; fix it by hand, then run again", endMarker, beginMarker)
	}
	before, after := s[:i], s[j+len(endMarker):]
	after = strings.TrimPrefix(strings.TrimPrefix(after, "\r"), "\n")
	if install {
		return []byte(before + block + after), nil
	}
	// The blank line Install put before the block goes with it.
	if strings.HasSuffix(before, "\n\n") {
		before = before[:len(before)-1]
	}
	return []byte(before + after), nil
}

func writeTarget(root *os.Root, t *target, data []byte, targets []target) (Change, error) {
	names := t.name
	for _, o := range targets {
		if o.alias == t.name {
			names = fmt.Sprintf("%s (and %s, the same file)", names, o.name)
		}
	}
	if data == nil {
		if err := root.Remove(t.name); err != nil {
			return Change{}, fmt.Errorf("delete %s: %w", t.name, err)
		}
		return Change{names + " (it held only the block)", "deleted"}, nil
	}
	if t.inPlace {
		f, err := root.OpenFile(t.name, os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			return Change{}, fmt.Errorf("open %s: %w", t.name, err)
		}
		_, err = f.Write(data)
		if err := errors.Join(err, f.Close()); err != nil {
			return Change{}, fmt.Errorf("write %s: %w", t.name, err)
		}
	} else if err := localfs.WriteAtomic(root, t.name, data, t.mode); err != nil {
		return Change{}, err //nolint:wrapcheck // localfs names the file
	}
	switch {
	case !t.exists:
		return Change{names, "created"}, nil
	case bytes.Contains(data, []byte(beginMarker)):
		return Change{names, "updated"}, nil
	default:
		return Change{names, "removed the block from"}, nil
	}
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
