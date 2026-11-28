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
	"github.com/entireio/entire-stream/internal/trigger"
)

var (
	sessionIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}$`)
	deviceName       = regexp.MustCompile(`^(COM|LPT)[0-9]$`)
)

const (
	// maxSubagentEntries bounds the subagent transcripts (agent-<id>.jsonl)
	// listed from one subagents directory.
	maxSubagentEntries = 1024
	// maxSubagentDirEntries bounds the entries read from it: Claude writes up
	// to four files per subagent (.jsonl, .meta.json, .forked-skill.json,
	// .forked-skill.marker.json), and other files are skipped.
	maxSubagentDirEntries = 1 << 14
)

// store is a directory of Claude transcripts, resolved from the configured
// home and a launch directory or a listed store name, never from a path
// found in a transcript. The home may be a
// user-managed symlink; the folders below it may not.
type store struct {
	home    string
	folders []string // opened one by one below home, never through links
	dir     string
	parent  string // subagent store: the root session that owns it
	launch  string // project store: the Claude launch directory it is encoded from
	// prefix is set, and dir is not a real path, while a project store's name
	// is known only by its start: its launch directory's encoded name is
	// over maxStoreName (see projectStore). findLong resolves it.
	prefix string
}

// folder is the store as a trigger.Folder, to watch it.
func (s *store) folder() *trigger.Folder { return &trigger.Folder{Home: s.home, Path: s.folders} }

func newStore(home string, folders ...string) *store {
	return &store{home: home, folders: folders, dir: filepath.Join(append([]string{home}, folders...)...)}
}

// maxStoreName is the longest project store name Claude uses as encoded.
const maxStoreName = 200

// projectStore is the Claude project directory of sessions launched in dir,
// named encodeDir(dir). A name over maxStoreName characters Claude cuts to
// that and appends '-' and a hash of dir, which differs between Claude's
// builds (Bun's and Node's): that store is returned with only its prefix
// known, and found by findLong, as Claude's own lookup does.
func projectStore(home, dir string) (*store, error) {
	if !filepath.IsAbs(home) || !filepath.IsAbs(dir) {
		return nil, errors.New("claude: the Claude home and the checkout must be absolute paths")
	}
	dir = filepath.Clean(dir)
	name := encodeDir(dir)
	if len(name) <= maxStoreName {
		s := newStore(home, "projects", name)
		s.launch = dir
		return s, nil
	}
	prefix := name[:maxStoreName] + "-"
	s := newStore(home, "projects", prefix+"*") // for messages only: never opened
	s.launch, s.prefix = dir, prefix
	return s, nil
}

// encodeDir is Claude's encoding of launch directory dir, its project store
// name up to maxStoreName characters: each UTF-16 code unit that isn't an
// ASCII letter or digit becomes '-', so a character outside the BMP (an
// emoji) becomes "--".
func encodeDir(dir string) string {
	var b strings.Builder
	for _, r := range dir {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r > 0xFFFF:
			b.WriteString("--")
		default:
			b.WriteByte('-')
		}
	}
	return b.String()
}

// storePrefix is how the project store names of dir and of every folder
// inside it start: its encoded name, cut as Claude cuts a long one.
func storePrefix(dir string) string {
	name := encodeDir(dir)
	return name[:min(len(name), maxStoreName)]
}

// findLong resolves s, a project store known only by its prefix: the store
// with that prefix holding transcript name, the newest written if several
// do, or nil when none does yet (or name is ""). It also returns every store
// with that prefix (at most maxListStores; links skipped).
func (s *store) findLong(name string) (found *store, candidates []*store, err error) {
	names, err := storeNames(s.home, maxStores)
	if err != nil {
		return nil, nil, err
	}
	var newest os.FileInfo
	for _, e := range names {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), s.prefix) {
			continue
		}
		if len(candidates) == maxListStores {
			break
		}
		st := newStore(s.home, "projects", e.Name())
		st.launch = s.launch
		candidates = append(candidates, st)
		if name == "" {
			continue
		}
		info, err := st.lstat(name)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if newest == nil || info.ModTime().After(newest.ModTime()) {
			found, newest = st, info
		}
	}
	return found, candidates, nil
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

// contains reports whether dir is an absolute path, after cleaning (so ..
// never escapes), at the checkout root or inside it. It only compares paths.
func (c checkout) contains(dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	dir = filepath.Clean(dir)
	for _, root := range c.roots {
		if rel, err := filepath.Rel(root, dir); err == nil && filepath.IsLocal(rel) {
			return true
		}
	}
	return false
}

// encoded returns how the project store names of the checkout root and its
// folders start, for the root as configured and with links resolved: a
// store whose name starts with one of them may hold the checkout's sessions
// (the encoding is lossy and long names are cut, so it may also hold a
// sibling's, e.g. /repo-other's for /repo).
func (c checkout) encoded() []string {
	names := make([]string, 0, len(c.roots))
	for _, root := range c.roots {
		names = append(names, storePrefix(root))
	}
	return names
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

func childSessionID(parent, agent string) string { return parent + childMark + agent }

// childMark is between a session's ID and its subagent's in the subagent's
// child stream ID.
const childMark = ":agent:"

// SessionFamily is the session a stream ID belongs to: a subagent's child
// stream (<session>:agent:<id>) belongs to its session; any other ID is
// its own.
func SessionFamily(id string) string {
	root, _, _ := strings.Cut(id, childMark)
	return root
}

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
	var ids []string
	for read := 0; ; {
		entries, err := dir.ReadDir(256)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list subagent transcripts: %w", err)
		}
		if read += len(entries); read > maxSubagentDirEntries {
			return nil, fmt.Errorf("subagent directory entry limit reached (%d)", maxSubagentDirEntries)
		}
		for _, entry := range entries {
			if id := agentIDFromFile(entry.Name()); id != "" {
				ids = append(ids, id)
			}
		}
		if len(ids) > maxSubagentEntries {
			return nil, fmt.Errorf("subagent transcript limit reached (%d)", maxSubagentEntries)
		}
	}
	slices.Sort(ids)
	return ids, nil
}
