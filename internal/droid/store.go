package droid

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// factoryFolder and sessionsFolder are where, below the Factory home, Droid
// keeps one folder of session files per working directory.
const (
	factoryFolder  = ".factory"
	sessionsFolder = "sessions"
)

// maxHeader bounds a session file's first line: one that doesn't end within
// it is not a header.
const maxHeader = 1 << 20

// sessionIDPattern is what a Droid session ID may be (Droid writes UUIDs):
// never a path, a session link, a device name or a terminal escape.
var sessionIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}$`)

// ValidID reports whether id can be a Droid session ID.
func ValidID(id string) bool { return sessionIDPattern.MatchString(id) }

var (
	slashes    = regexp.MustCompile(`/+`)
	separators = regexp.MustCompile(`[\\/]+`)
	drive      = regexp.MustCompile(`^([A-Za-z]):`)
)

// folderName is Droid's name for the session folder of working directory
// dir (its links resolved), by this system's rule (folderNameOn).
func folderName(dir string) string { return folderNameOn(runtime.GOOS, dir) }

// folderNameOn is Droid's name for the session folder of dir on goos, read
// from Droid 1.5.0's builds (getSessionsDirectory), which differ:
//
//   - on Windows: "-", then dir without trailing \ or /, a leading drive's
//     colon dropped and each run of \ or / as one -
//     (C:\Users\me\repo is -C-Users-me-repo);
//   - elsewhere: "-", then dir without leading and trailing slashes and with
//     each run of slashes as one - (/Users/me/repo is -Users-me-repo).
//
// Other characters stay.
func folderNameOn(goos, dir string) string {
	if goos == "windows" {
		dir = drive.ReplaceAllString(strings.TrimRight(dir, `\/`), "$1")
		return "-" + separators.ReplaceAllString(dir, "-")
	}
	return "-" + slashes.ReplaceAllString(strings.Trim(dir, "/"), "-")
}

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]`)

// cliFolderName is the Entire CLI's name for the same folder
// (GetSessionDir): every character but letters and digits as -. It equals
// folderName for a path with no punctuation; both are scanned.
func cliFolderName(dir string) string {
	return nonAlnum.ReplaceAllString(dir, "-")
}

// store is one session folder, <home>/.factory/sessions/<folder>, opened
// below home without following links (home itself may be a link the user
// made).
type store struct {
	home   string // the Factory home's .factory folder, absolute
	folder string // the session folder's name
	dir    string // <home>/sessions/<folder>, for messages and watching
}

func newStore(home, folder string) *store {
	factory := filepath.Join(home, factoryFolder)
	return &store{home: factory, folder: folder, dir: filepath.Join(factory, sessionsFolder, folder)}
}

func (s *store) openRoot() (*os.Root, error) {
	root, err := os.OpenRoot(s.home)
	if err != nil {
		return nil, fmt.Errorf("open Droid's home: %w", err)
	}
	path := s.home
	for _, name := range []string{sessionsFolder, s.folder} {
		path = filepath.Join(path, name)
		child, err := localfs.Child(root, name)
		if err != nil {
			// localfs.Child has no sentinel for a link or a file: look again.
			if info, lerr := root.Lstat(name); lerr == nil && info.Mode().Type() != os.ModeDir {
				err = fmt.Errorf("%w: %s", ErrNotRegular, path)
			}
		}
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("open Droid's session folder: %w", err)
		}
		root = child
	}
	return root, nil
}

// openRead opens session file name read-only, refusing links on every
// component below the Factory home.
func (s *store) openRead(name string) (*os.File, error) {
	root, err := s.openRoot()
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

// ErrNotRegular: a session file, or its session folder, is a symbolic link
// or not a regular file or directory.
var ErrNotRegular = errors.New("the Droid session file or its folder is a symbolic link or not a regular file")

// present reports whether session file name exists, refusing anything but
// a regular file, and reads its header when it does (with header's errors).
func (s *store) present(name string) (bool, header, error) {
	if filepath.Base(name) != name {
		return false, header{}, errors.New("invalid session file name")
	}
	root, err := s.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return false, header{}, nil
	}
	if err != nil {
		return false, header{}, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, header{}, nil
	}
	if err != nil {
		return false, header{}, fmt.Errorf("inspect session file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return false, header{}, ErrNotRegular
	}
	h, err := readHeader(root, name)
	return true, h, err
}

// header is a session file's first line, session_start.
type header struct {
	ID  string `json:"id"`
	CWD string `json:"cwd"`
	// CallingSessionID is set on a Worker's (subagent's) session: the
	// session that launched it.
	CallingSessionID string `json:"callingSessionId"`
}

// worker reports whether the session is a Worker's, not a user's.
func (h header) worker() bool { return h.CallingSessionID != "" }

var (
	// errNoHeader: the file's first line is not complete yet (Droid is
	// writing it, or rewriting the file).
	errNoHeader = errors.New("no Droid session header yet")
	// errBadHeader: the file's first line is complete, or none ends within
	// maxHeader, but is not a session_start with a valid session ID.
	errBadHeader = errors.New("the first line is not a Droid session header")
)

// readHeader reads the header of session file name in the session folder
// opened as root.
func readHeader(root *os.Root, name string) (header, error) {
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return header{}, fmt.Errorf("open session file: %w", err)
	}
	defer f.Close()
	line, err := bufio.NewReader(io.LimitReader(f, maxHeader+1)).ReadBytes('\n')
	switch {
	case err == nil:
	case len(line) > maxHeader:
		return header{}, errBadHeader
	case errors.Is(err, io.EOF):
		return header{}, errNoHeader
	default:
		return header{}, fmt.Errorf("read session file: %w", err)
	}
	var h struct {
		header

		Type string `json:"type"`
	}
	if json.Unmarshal(line, &h) != nil || h.Type != "session_start" || !ValidID(h.ID) {
		return header{}, errBadHeader
	}
	return h.header, nil
}

// headers reads the headers of scanned files, keeping the last one's
// session folder open: consecutive files of a folder open it once.
type headers struct {
	st   *store
	root *os.Root
	err  error // opening st's folder
}

func (h *headers) read(f sessionFile) (header, error) {
	if f.store != h.st {
		h.close()
		h.st = f.store
		h.root, h.err = f.store.openRoot()
	}
	if h.err != nil {
		return header{}, h.err
	}
	return readHeader(h.root, f.name)
}

func (h *headers) close() {
	if h.root != nil {
		_ = h.root.Close()
		h.root = nil
	}
}

// sessionFile is a regular .jsonl file of a session folder.
type sessionFile struct {
	store *store
	name  string
	info  fs.FileInfo
}

// sessionFiles is entries' regular .jsonl files.
func sessionFiles(st *store, entries []fs.DirEntry) []sessionFile {
	var files []sessionFile
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".jsonl") || !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue // removed since
		}
		files = append(files, sessionFile{st, e.Name(), info})
	}
	return files
}

// readDir lists s's entries, at most maxFolderFiles+1 of them, without
// following links.
func (s *store) readDir() ([]fs.DirEntry, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return readDir(root, s.dir, maxFolderFiles)
}

// readDir lists root's entries (root is path), at most limit+1 of them.
func readDir(root *os.Root, path string, limit int) ([]fs.DirEntry, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open Droid session folder %s: %w", path, err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(limit + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list Droid session folder %s: %w", path, err)
	}
	return entries, nil
}
