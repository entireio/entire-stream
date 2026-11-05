package pi

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

// sessionsFolder is the folder of Pi's home holding one folder of session
// files per working directory.
const sessionsFolder = "sessions"

// maxHeader bounds the scan for a session file's header, as Pi's
// MAX_SESSION_HEADER_SCAN_BYTES does: a header that doesn't end within it
// is not one.
const maxHeader = 1 << 20

// sessionIDPattern is what a Pi session ID may be (Pi writes uuidv7s):
// never a path, a device name or a terminal escape.
var sessionIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}$`)

// folderName is Pi's name for the session folder of working directory dir
// (getDefaultSessionDir): "--", dir without one leading separator and with
// every /, \ and : as -, then "--".
func folderName(dir string) string {
	trimmed := dir
	if strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, `\`) {
		trimmed = trimmed[1:]
	}
	return "--" + strings.NewReplacer("/", "-", `\`, "-", ":", "-").Replace(trimmed) + "--"
}

// newSessionFile is a new session file name as Pi makes them:
// <ISO time with : and . as ->_<uuidv7>.jsonl. Pi keeps the name it is
// given with --session but writes its own session ID in the header.
func newSessionFile(now time.Time) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate a session file name: %w", err)
	}
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(now.UnixMilli()))
	copy(b[:6], ms[2:])
	b[6] = b[6]&0x0f | 0x70
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	stamp := strings.NewReplacer(":", "-", ".", "-").Replace(now.UTC().Format("2006-01-02T15:04:05.000Z"))
	return stamp + "_" + h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:] + ".jsonl", nil
}

// store is one session folder, <home>/sessions/<folder>, opened below home
// without following links (home itself may be a link the user made).
type store struct {
	home   string // Pi's home, absolute
	folder string // the session folder's name
	dir    string // <home>/sessions/<folder>, for messages and watching
}

func newStore(home, folder string) *store {
	return &store{home: home, folder: folder, dir: filepath.Join(home, sessionsFolder, folder)}
}

func (s *store) openRoot() (*os.Root, error) {
	root, err := os.OpenRoot(s.home)
	if err != nil {
		return nil, fmt.Errorf("open Pi's home: %w", err)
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
			return nil, fmt.Errorf("open Pi's session folder: %w", err)
		}
		root = child
	}
	return root, nil
}

// openRead opens session file name read-only, refusing links on every
// component below Pi's home.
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
var ErrNotRegular = errors.New("the Pi session file or its folder is a symbolic link or not a regular file")

// present reports whether session file name exists, refusing anything but
// a regular file, and reads its header when it does (with header's errors),
// opening the session folder once.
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

// header is a session file's first line.
type header struct {
	ID  string `json:"id"`
	CWD string `json:"cwd"`
}

var (
	// errNoHeader: the file's first entry is not complete yet.
	errNoHeader = errors.New("no Pi session header yet")
	// errBadHeader: the file's first entry (firstEntry) is complete, or
	// none ends within maxHeader, but is not a Pi session header with a
	// valid session ID.
	errBadHeader = errors.New("the first entry is not a Pi session header")
)

// readHeader reads the header of session file name in the session folder
// opened as root.
func readHeader(root *os.Root, name string) (header, error) {
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return header{}, fmt.Errorf("open session file: %w", err)
	}
	defer f.Close()
	line, terminated, over := firstEntry(f)
	switch {
	case over:
		return header{}, errBadHeader
	case !terminated:
		return header{}, errNoHeader // Pi may be writing it
	}
	var h struct {
		header

		Type string `json:"type"`
	}
	if json.Unmarshal(line, &h) != nil || h.Type != "session" || !sessionIDPattern.MatchString(h.ID) {
		return header{}, errBadHeader
	}
	return h.header, nil
}

// continuableIn reports whether Pi's --continue may pick session file name
// of the session folder opened as root (findMostRecentSession): its first
// entry, ending within maxHeader bytes or at the end of the file, is a
// session header with a string ID, which it returns (it may not match
// sessionIDPattern).
func continuableIn(root *os.Root, name string) (string, bool) {
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return "", false
	}
	defer f.Close()
	first, _, over := firstEntry(f)
	if over {
		return "", false
	}
	var h struct {
		Type string `json:"type"`
		ID   any    `json:"id"`
	}
	if json.Unmarshal(first, &h) != nil {
		return "", false
	}
	id, isString := h.ID.(string)
	return id, h.Type == "session" && isString
}

// firstEntry finds a session file's first entry as Pi's readSessionHeader
// does: the first line that is JSON, skipping blank and malformed ones.
// terminated is false when r ended first; line is then the rest after the
// last newline, which Pi reads as a final line. over is true when no entry
// ends within maxHeader bytes.
func firstEntry(r io.Reader) (line []byte, terminated, over bool) {
	br := bufio.NewReader(io.LimitReader(r, maxHeader+1))
	n := 0
	for {
		l, err := br.ReadBytes('\n')
		if n += len(l); n > maxHeader {
			return nil, false, true
		}
		if err != nil {
			return l, false, false
		}
		if len(bytes.TrimSpace(l)) > 0 && json.Valid(l) {
			return l, true, false
		}
	}
}

// headers reads the headers of scanned files, keeping the last one's
// session folder open: consecutive files of a folder open it once, not
// Pi's home, its sessions folder and the folder again for each file.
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
