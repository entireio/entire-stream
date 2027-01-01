package grok

import (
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
)

// Grok keeps each session in <home>/sessions/<group>/<session ID>/, where the
// group is named after the folder the session was started in.
const (
	sessionsFolder = "sessions"
	updatesFile    = "updates.jsonl" // the conversation, only appended to
	summaryFile    = "summary.json"
	groupPathFile  = ".cwd" // in a group with a shortened name: its folder
	maxGroupName   = 255    // the longest encoded folder Grok names a group with
	maxSmallFile   = 1 << 20
	kindSubagent   = "subagent" // summary.json's session_kind
)

// sessionIDPattern is a Grok session ID: a UUID, also one given with
// --session-id. Grok takes anything else for a session's title.
var sessionIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)

// ValidID reports whether id can be a Grok session ID.
func ValidID(id string) bool { return sessionIDPattern.MatchString(id) }

// ErrNotRegular: a session's file, or a folder it is in, is a symbolic link
// or not a regular file or directory.
var ErrNotRegular = errors.New("the Grok session file or its folder is a symbolic link or not a regular file")

// place is a folder below the Grok home, opened without following links (the
// home itself may be a link the user made).
type place struct {
	home  string
	parts []string
}

func (p place) child(name string) place {
	return place{p.home, append(append([]string(nil), p.parts...), name)}
}

func (p place) path(name string) string {
	return filepath.Join(append(append([]string{p.home}, p.parts...), name)...)
}

func (p place) open() (*os.Root, error) {
	root, err := os.OpenRoot(p.home)
	if err != nil {
		return nil, fmt.Errorf("open Grok's home: %w", err)
	}
	for _, name := range p.parts {
		child, err := localfs.Child(root, name)
		if err != nil {
			// localfs.Child has no sentinel for a link or a file: look again.
			if info, lerr := root.Lstat(name); lerr == nil && info.Mode().Type() != os.ModeDir {
				err = ErrNotRegular
			}
		}
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("open Grok's %s folder: %w", name, err)
		}
		root = child
	}
	return root, nil
}

// stat is file name's info; false when it doesn't exist (yet).
func (p place) stat(name string) (fs.FileInfo, bool, error) {
	root, err := p.open()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("inspect Grok's %s: %w", name, err)
	case !info.Mode().IsRegular():
		return nil, false, ErrNotRegular
	}
	return info, true, nil
}

func (p place) openRead(name string) (*os.File, error) {
	root, err := p.open()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return nil, fmt.Errorf("open Grok's %s: %w", name, err)
	}
	return f, nil
}

// readSmall reads a file of at most maxSmallFile bytes.
func (p place) readSmall(name string) ([]byte, error) {
	f, err := p.openRead(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSmallFile+1))
	if err != nil {
		return nil, fmt.Errorf("read Grok's %s: %w", name, err)
	}
	if len(data) > maxSmallFile {
		return nil, fmt.Errorf("Grok's %s is too large", name) //nolint:staticcheck // a name
	}
	return data, nil
}

// folders lists the names of p's folders, reading at most maxEntries entries;
// more reports that there were more.
func (p place) folders() (names []string, more bool, err error) {
	root, err := p.open()
	if err != nil {
		return nil, false, err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, false, fmt.Errorf("open Grok's sessions: %w", err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(maxEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, false, fmt.Errorf("list Grok's sessions: %w", err)
	}
	for _, e := range entries[:min(len(entries), maxEntries)] {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names, len(entries) > maxEntries, nil
}

// summary is what a session's summary.json says about it.
type summary struct {
	Info struct {
		ID  string `json:"id"`
		CWD string `json:"cwd"`
	} `json:"info"`
	Kind string `json:"session_kind"`
}

func (p place) summary() (summary, error) {
	data, err := p.readSmall(summaryFile)
	if err != nil {
		return summary{}, err
	}
	var s summary
	if err := json.Unmarshal(data, &s); err != nil {
		return summary{}, fmt.Errorf("read Grok's %s: %w", summaryFile, err)
	}
	return s, nil
}

// groupName is the group of the sessions started in dir: its resolved path
// with every byte but RFC 3986's unreserved ones percent-encoded.
func groupName(dir string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for _, c := range []byte(resolved(dir)) {
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', strings.IndexByte("-._~", c) >= 0:
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&15])
		}
	}
	return b.String()
}

// resolved is dir with symbolic links resolved, as Grok names folders, or
// dir when it can't be.
func resolved(dir string) string {
	if r, err := filepath.EvalSymlinks(dir); err == nil {
		return r
	}
	return filepath.Clean(dir)
}
