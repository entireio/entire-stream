// Package sessionfiles reads an agent's folders of JSONL session files
// safely: rooted below the agent's home, never through a symbolic link,
// with bounded listings. It finds a session by its ID or an ID prefix and
// lists sessions newest first. The agent package says how its folders are
// named and how a file's header is read; this package knows no agent.
package sessionfiles

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Limits of a scan and of what List reads.
const (
	MaxFolders     = 256     // session folders matching the checkout
	MaxFolderFiles = 1 << 14 // entries read from one folder
	MaxListed      = 500     // sessions List returns
	MaxHeaders     = 1 << 14 // headers List reads, newest first
)

var (
	// ErrNotRegular: a file, or a folder on its path, is a symbolic link or
	// not a regular file or directory.
	ErrNotRegular = errors.New("a symbolic link or not a regular file")
	// ErrUnknown: no session has the ID or an ID starting with it.
	ErrUnknown = errors.New("no such session")
	// ErrAmbiguous: the ID prefix matches several sessions.
	ErrAmbiguous = errors.New("the ID prefix matches several sessions")
)

// Store is the folder Home/Path..., opened without following a link below
// Home (Home itself may be one the user made).
type Store struct {
	Home string
	Path []string
	Dir  string // the folder's path, for messages
}

func NewStore(home string, path ...string) *Store {
	return &Store{Home: home, Path: path, Dir: filepath.Join(append([]string{home}, path...)...)}
}

// Child is the store of folder name inside s.
func (s *Store) Child(name string) *Store {
	return NewStore(s.Home, append(slices.Clone(s.Path), name)...)
}

// Root opens the folder. The caller closes it.
func (s *Store) Root() (*os.Root, error) {
	root, err := os.OpenRoot(s.Home)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", s.Home, err)
	}
	path := s.Home
	for _, name := range s.Path {
		path = filepath.Join(path, name)
		child, err := localfs.Child(root, name)
		if err != nil {
			if info, lerr := root.Lstat(name); lerr == nil && info.Mode().Type() != os.ModeDir {
				err = fmt.Errorf("%w: %s", ErrNotRegular, path)
			}
		}
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", s.Dir, err)
		}
		root = child
	}
	return root, nil
}

// Open opens file name read-only.
func (s *Store) Open(name string) (*os.File, error) {
	root, err := s.Root()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return nil, fmt.Errorf("open session file: %w", err)
	}
	return f, nil
}

// Present reports whether file name exists in the folder, refusing
// anything but a regular file. A missing folder is a missing file. With
// root, the open folder is handed to read (e.g. to read the header) when
// the file exists.
func (s *Store) Present(name string, read func(root *os.Root) error) (bool, error) {
	if filepath.Base(name) != name || name == "." || name == ".." {
		return false, errors.New("invalid session file name")
	}
	root, err := s.Root()
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect session file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return false, ErrNotRegular
	}
	if read != nil {
		return true, read(root)
	}
	return true, nil
}

// ReadDir lists the folder's entries, at most MaxFolderFiles+1 of them.
func (s *Store) ReadDir() ([]fs.DirEntry, error) {
	root, err := s.Root()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", s.Dir, err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(MaxFolderFiles + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list %s: %w", s.Dir, err)
	}
	return entries, nil
}

// File is a regular .jsonl file of a store.
type File struct {
	Store *Store
	Name  string
	Info  fs.FileInfo
}

func (f File) Path() string { return filepath.Join(f.Store.Dir, f.Name) }

// Files is entries' regular .jsonl files.
func Files(s *Store, entries []fs.DirEntry) []File {
	var files []File
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".jsonl") || !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue // removed since
		}
		files = append(files, File{s, e.Name(), info})
	}
	return files
}

// NewestFirst sorts files by modification time, newest first.
func NewestFirst(files []File) {
	slices.SortFunc(files, func(a, b File) int {
		return cmp.Or(b.Info.ModTime().Compare(a.Info.ModTime()), strings.Compare(a.Name, b.Name))
	})
}

// Scan lists the session files of the folders of sessions whose name
// matches. A missing sessions folder has none. Past MaxFolders matching
// folders, or MaxFolderFiles entries in one, it fails when strict and stops
// there otherwise.
func Scan(sessions *Store, match func(folder string) bool, strict bool) ([]File, error) {
	folders, err := sessions.ReadDir()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(folders) > MaxFolderFiles && strict {
		return nil, fmt.Errorf("%s has more than %d entries; not searching them", sessions.Dir, MaxFolderFiles)
	}
	var files []File
	matched := 0
	for _, e := range folders[:min(len(folders), MaxFolderFiles)] {
		if !e.IsDir() || !match(e.Name()) {
			continue
		}
		if matched++; matched > MaxFolders {
			if strict {
				return nil, fmt.Errorf("more than %d session folders match the checkout", MaxFolders)
			}
			break
		}
		st := sessions.Child(e.Name())
		entries, err := st.ReadDir()
		if err != nil {
			return nil, err
		}
		if len(entries) > MaxFolderFiles {
			if strict {
				return nil, fmt.Errorf("session folder %s has more than %d entries", st.Dir, MaxFolderFiles)
			}
			entries = entries[:MaxFolderFiles]
		}
		files = append(files, Files(st, entries)...)
	}
	return files, nil
}

// Header is what an agent reads from a session file's header: its ID, and
// whether the session counts (in the checkout, not a subagent's).
type Header interface {
	SessionID() string
}

// Headers reads files' headers with read, keeping the last folder open so
// consecutive files of one folder open it once. Close it after use.
type Headers[H Header] struct {
	read func(root *os.Root, name string) (H, error)
	st   *Store
	root *os.Root
	err  error
}

func NewHeaders[H Header](read func(root *os.Root, name string) (H, error)) *Headers[H] {
	return &Headers[H]{read: read}
}

func (h *Headers[H]) Read(f File) (H, error) {
	if f.Store != h.st {
		h.Close()
		h.st = f.Store
		h.root, h.err = f.Store.Root()
	}
	if h.err != nil {
		var zero H
		return zero, h.err
	}
	return h.read(h.root, f.Name)
}

func (h *Headers[H]) Close() {
	if h.root != nil {
		_ = h.root.Close()
		h.root = nil
	}
}

// AmbiguousError is Locate's refusal of an ID prefix several sessions'
// IDs start with; it matches ErrAmbiguous.
type AmbiguousError struct {
	Prefix string
	IDs    []string // sorted
}

func (e *AmbiguousError) Error() string {
	shown := strings.Join(e.IDs[:min(len(e.IDs), 5)], ", ")
	if len(e.IDs) > 5 {
		shown += ", …"
	}
	return e.Prefix + " matches " + shown
}

func (e *AmbiguousError) Is(target error) bool { return target == ErrAmbiguous }

// Found is a session file and its header.
type Found[H Header] struct {
	File   File
	Header H
}

// Locate finds the file whose header ID is id or, if none is, starts with
// id, among the files whose header keep accepts; of several files with the
// ID, the newest. It returns ErrUnknown or an *AmbiguousError.
func Locate[H Header](files []File, hs *Headers[H], keep func(H) bool, id string) (Found[H], error) {
	var exact, prefixed []Found[H]
	for _, f := range files {
		h, err := hs.Read(f)
		if err != nil || !keep(h) {
			continue
		}
		switch hid := h.SessionID(); {
		case hid == id:
			exact = append(exact, Found[H]{f, h})
		case strings.HasPrefix(hid, id):
			prefixed = append(prefixed, Found[H]{f, h})
		}
	}
	matches := exact
	if len(matches) == 0 {
		matches = prefixed
	}
	if len(matches) == 0 {
		return Found[H]{}, ErrUnknown
	}
	var ids []string
	for _, m := range matches {
		if !slices.Contains(ids, m.Header.SessionID()) {
			ids = append(ids, m.Header.SessionID())
		}
	}
	if len(ids) > 1 {
		slices.Sort(ids)
		return Found[H]{}, &AmbiguousError{Prefix: id, IDs: ids}
	}
	return slices.MaxFunc(matches, func(a, b Found[H]) int { return a.File.Info.ModTime().Compare(b.File.Info.ModTime()) }), nil
}

// List is the files whose header keep accepts, newest first: at most
// MaxListed, reading at most MaxHeaders headers.
func List[H Header](files []File, hs *Headers[H], keep func(H) bool) []Found[H] {
	NewestFirst(files)
	var found []Found[H]
	for i, f := range files {
		if i >= MaxHeaders || len(found) >= MaxListed {
			break
		}
		h, err := hs.Read(f)
		if err != nil || !keep(h) {
			continue
		}
		found = append(found, Found[H]{f, h})
	}
	return found
}

// Checkout is the directory tree sessions must have run in: the checkout
// root as given and, if it differs, with links resolved.
type Checkout struct{ Roots []string }

func NewCheckout(repo string) Checkout {
	clean := filepath.Clean(repo)
	c := Checkout{Roots: []string{clean}}
	if r, err := filepath.EvalSymlinks(clean); err == nil && r != clean {
		c.Roots = append(c.Roots, r)
	}
	return c
}

// Contains reports whether dir is an absolute path, once cleaned, at the
// checkout root or inside it. It only compares paths.
func (c Checkout) Contains(dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	dir = filepath.Clean(dir)
	for _, root := range c.Roots {
		if rel, err := filepath.Rel(root, dir); err == nil && filepath.IsLocal(rel) {
			return true
		}
	}
	return false
}

// Relative is dir relative to the checkout root ("." for the root), or dir
// itself when it is outside.
func (c Checkout) Relative(dir string) string {
	for _, root := range c.Roots {
		if rel, err := filepath.Rel(root, dir); err == nil && filepath.IsLocal(rel) {
			return rel
		}
	}
	return dir
}

// Resolved is dir with its links resolved, as an agent's process.cwd()
// reports it; dir itself when it can't be resolved.
func Resolved(dir string) string {
	if r, err := filepath.EvalSymlinks(dir); err == nil {
		return r
	}
	return dir
}
