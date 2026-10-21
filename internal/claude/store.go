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
}

func newStore(home string, folders ...string) *store {
	return &store{home: home, folders: folders, dir: filepath.Join(append([]string{home}, folders...)...)}
}

// projectStore is the checkout's Claude project directory. Claude encodes the
// launch directory by replacing non-ASCII-alphanumerics with '-'.
func projectStore(home, repo string) (*store, error) {
	if !filepath.IsAbs(home) || !filepath.IsAbs(repo) {
		return nil, errors.New("claude: the Claude home and the checkout must be absolute paths")
	}
	return newStore(home, "projects", nonAlphanumeric.ReplaceAllString(repo, "-")), nil
}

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
