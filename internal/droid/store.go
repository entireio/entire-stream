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
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionfiles"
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

var slashes = regexp.MustCompile(`/+`)

// folderName is Droid's name for the session folder of working directory
// dir (its links resolved): "-", then dir without leading and trailing
// slashes and with each run of slashes as one -. Other characters stay.
func folderName(dir string) string {
	return "-" + slashes.ReplaceAllString(strings.Trim(dir, "/"), "-")
}

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]`)

// cliFolderName is the Entire CLI's name for the same folder
// (GetSessionDir): every character but letters and digits as -. It equals
// folderName for a path with no punctuation; both are scanned.
func cliFolderName(dir string) string {
	return nonAlnum.ReplaceAllString(dir, "-")
}

// store is one session folder, <home>/.factory/sessions/<folder>.
type store struct {
	fs                *sessionfiles.Store
	home, folder, dir string // home is the Factory home's .factory folder
}

func newStore(home, folder string) *store {
	factory := filepath.Join(home, factoryFolder)
	fs := sessionfiles.NewStore(factory, sessionsFolder, folder)
	return &store{fs: fs, home: factory, folder: folder, dir: fs.Dir}
}

func (s *store) openRoot() (*os.Root, error)            { return s.fs.Root() }
func (s *store) openRead(name string) (*os.File, error) { return s.fs.Open(name) }
func (s *store) readDir() ([]fs.DirEntry, error)        { return s.fs.ReadDir() }

// ErrNotRegular: a session file, or its session folder, is a symbolic link
// or not a regular file or directory.
var ErrNotRegular = sessionfiles.ErrNotRegular

// present reports whether session file name exists, refusing anything but
// a regular file, and reads its header when it does.
func (s *store) present(name string) (bool, header, error) {
	var h header
	ok, err := s.fs.Present(name, func(root *os.Root) (err error) {
		h, err = readHeader(root, name)
		return err
	})
	return ok, h, err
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

func (h header) SessionID() string { return h.ID }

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
