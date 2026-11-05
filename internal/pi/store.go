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
	"regexp"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionfiles"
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

// store is one session folder, <home>/sessions/<folder>.
type store struct {
	fs                *sessionfiles.Store
	home, folder, dir string
}

func newStore(home, folder string) *store {
	fs := sessionfiles.NewStore(home, sessionsFolder, folder)
	return &store{fs: fs, home: home, folder: folder, dir: fs.Dir}
}

func (s *store) openRoot() (*os.Root, error)            { return s.fs.Root() }
func (s *store) openRead(name string) (*os.File, error) { return s.fs.Open(name) }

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

// header is a session file's first line.
type header struct {
	ID  string `json:"id"`
	CWD string `json:"cwd"`
}

func (h header) SessionID() string { return h.ID }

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
