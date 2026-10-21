package claude

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Copied from internal/streamobserver/store.go and subagents.go (Claude
// parts only): the two paths stay independent.

var (
	nonAlphanumeric  = regexp.MustCompile(`[^a-zA-Z0-9]`)
	sessionIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}$`)
	deviceName       = regexp.MustCompile(`^(COM|LPT)[0-9]$`)
)

// maxSubagentEntries bounds the metadata work of listing one subagents
// directory.
const maxSubagentEntries = 1024

// store is a directory of Claude transcripts, resolved from the configured
// home and checkout, never from a hook-supplied path. The home may be a
// user-managed symlink; the folders below it may not.
type store struct {
	home    string
	folders []string // opened one by one below home, never through links
	dir     string
	parent  string // subagent store: the root session that owns it
	launch  string // project store: the Claude launch directory it is encoded from
}

func newStore(home string, folders ...string) *store {
	return &store{home: home, folders: folders, dir: filepath.Join(append([]string{home}, folders...)...)}
}

// projectStore is the Claude project directory of sessions launched in dir.
// Claude encodes its launch directory by replacing non-ASCII-alphanumerics
// with '-'.
func projectStore(home, dir string) (*store, error) {
	if !filepath.IsAbs(home) || !filepath.IsAbs(dir) {
		return nil, errors.New("claude: the Claude home and the checkout must be absolute paths")
	}
	dir = filepath.Clean(dir)
	s := newStore(home, "projects", nonAlphanumeric.ReplaceAllString(dir, "-"))
	s.launch = dir
	return s, nil
}

// holds reports whether transcript is session id's file in s: the
// hook-supplied path is only compared with the derived one, never opened.
func (s *store) holds(id, transcript string) bool {
	_, path, err := s.file(id)
	return err == nil && path == filepath.Clean(transcript)
}

// checkout is the directory tree Claude sessions must be launched in: the
// checkout root as configured and, if it differs, with links resolved.
type checkout struct{ roots []string }

func newCheckout(repo string) checkout {
	clean := filepath.Clean(repo)
	c := checkout{roots: []string{clean}}
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != clean {
		c.roots = append(c.roots, resolved)
	}
	return c
}

// dirs returns dir, cleaned, and its ancestors up to the checkout root,
// innermost first, or nil when dir is not an absolute path inside the
// checkout (after cleaning, so .. never escapes it). It only compares paths.
func (c checkout) dirs(dir string) []string {
	if !filepath.IsAbs(dir) {
		return nil
	}
	dir = filepath.Clean(dir)
	for _, root := range c.roots {
		rel, err := filepath.Rel(root, dir)
		if err != nil || !filepath.IsLocal(rel) {
			continue
		}
		var dirs []string
		for d := dir; ; d = filepath.Dir(d) {
			dirs = append(dirs, d)
			if d == root || d == filepath.Dir(d) {
				return dirs
			}
		}
	}
	return nil
}

// contains reports whether dir is the checkout root or inside it.
func (c checkout) contains(dir string) bool { return c.dirs(dir) != nil }

// validSessionID refuses IDs that could become paths, device names or
// terminal escapes.
func validSessionID(id string) error {
	if !sessionIDPattern.MatchString(id) {
		return errors.New("invalid Claude session ID")
	}
	upper := strings.ToUpper(id)
	if upper == "CON" || upper == "PRN" || upper == "AUX" || upper == "NUL" || deviceName.MatchString(upper) {
		return errors.New("reserved Claude session ID")
	}
	return nil
}

// file is the transcript name and path of session (or, in a subagent store,
// agent) id.
func (s *store) file(id string) (name, path string, err error) {
	if err := validSessionID(id); err != nil {
		return "", "", err
	}
	name = id + ".jsonl"
	if s.parent != "" {
		name = "agent-" + name
	}
	return name, filepath.Join(s.dir, name), nil
}

// subagents is a root session's child transcript store
// (<session-id>/subagents), derived from this store, never from a hook path.
func (s *store) subagents(parent string) (*store, error) {
	if err := validSessionID(parent); err != nil {
		return nil, err
	}
	if s.parent != "" {
		return nil, errors.New("claude: subagent stores must be anchored at the root session")
	}
	child := newStore(s.home, append(slices.Clone(s.folders), parent, "subagents")...)
	child.parent = parent
	return child, nil
}

func (s *store) openRoot() (*os.Root, error) {
	root, err := os.OpenRoot(s.home)
	if err != nil {
		return nil, fmt.Errorf("open Claude home: %w", err)
	}
	for _, folder := range s.folders {
		child, err := localfs.Child(root, folder)
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("open Claude session folder: %w", err)
		}
		root = child
	}
	return root, nil
}

// openRead opens a transcript read-only, refusing links on every component
// below the home.
func (s *store) openRead(name string) (*os.File, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return nil, fmt.Errorf("open transcript file: %w", err)
	}
	return f, nil
}

func (s *store) lstat(name string) (os.FileInfo, error) {
	if filepath.Base(name) != name {
		return nil, errors.New("invalid transcript name")
	}
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil {
		return nil, fmt.Errorf("inspect transcript file: %w", err)
	}
	return info, nil
}

// errNotRegular reports a transcript that is a link or not a file.
var errNotRegular = errors.New("transcript is not a regular file (no symlinks)")

// present reports whether the transcript exists, refusing anything but a
// regular file.
func (s *store) present(name string) (bool, error) {
	info, err := s.lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, errNotRegular
	}
	return true, nil
}

func childSessionID(parent, agent string) string { return parent + ":agent:" + agent }

func agentIDFromFile(name string) string {
	id, ok := strings.CutPrefix(name, "agent-")
	if !ok {
		return ""
	}
	id, ok = strings.CutSuffix(id, ".jsonl")
	if !ok || validSessionID(id) != nil {
		return ""
	}
	return id
}

// listAgents enumerates only this subagents store, never the global Claude
// store, with bounded metadata work.
func (s *store) listAgents() ([]string, error) {
	root, err := s.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open subagent directory: %w", err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(maxSubagentEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list subagent transcripts: %w", err)
	}
	if len(entries) > maxSubagentEntries {
		return nil, fmt.Errorf("subagent directory entry limit reached (%d)", maxSubagentEntries)
	}
	var ids []string
	for _, entry := range entries {
		if id := agentIDFromFile(entry.Name()); id != "" {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}
