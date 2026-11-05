package pi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// Why Expect, Locate or Latest refused a session. Each error wraps one of
// these (or ErrNotRegular), with what was found.
var (
	// ErrInvalidID: not a Pi session ID or ID prefix.
	ErrInvalidID = errors.New("not a valid Pi session ID")
	// ErrUnknownSession: none of the checkout's session files has the ID
	// (or, for Latest, a header Pi's --continue accepts).
	ErrUnknownSession = errors.New("no such Pi session")
	// ErrAmbiguousID: the ID is a prefix of several sessions' IDs.
	ErrAmbiguousID = errors.New("the ID prefix matches several Pi sessions")
	// ErrOutsideCheckout: the session ran, or is launched, outside the
	// checkout.
	ErrOutsideCheckout = errors.New("the Pi session is not in this checkout")
	// ErrOutsideSessions: the path is not a session file directly in a
	// session folder of Pi's home.
	ErrOutsideSessions = errors.New("not a session file in Pi's sessions folder")
	// ErrSessionDirSet: a settings file moves Pi's sessions elsewhere.
	ErrSessionDirSet = errors.New("Pi's sessionDir setting is set") //nolint:staticcheck // Pi is a name
)

// maxSettings bounds reading a settings file.
const maxSettings = 1 << 20

// Expect is the session about to be launched in dir (the checkout root or a
// folder inside it) writing to file: file is a path in a session folder of
// Pi's home, which may not exist yet, or "" for a new file in the folder Pi
// names after dir (with its links resolved, as process.cwd() is), named as
// Pi names them. An existing file's header gives the ID; one that
// has no complete header yet is read by Follow once it has.
func Expect(cfg Config, dir, file string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	repo := sessionfiles.NewCheckout(cfg.Repo)
	if !repo.Contains(dir) {
		return Session{}, fmt.Errorf("pi: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	if file == "" {
		name, err := newSessionFile(time.Now())
		if err != nil {
			return Session{}, err
		}
		st := newStore(cfg.PiHome, folderName(sessionfiles.Resolved(dir)))
		return Session{Dir: dir, File: filepath.Join(st.dir, name), store: st, name: name}, nil
	}
	sessions := filepath.Join(cfg.PiHome, sessionsFolder)
	if !filepath.IsAbs(file) || filepath.Clean(file) != file || !strings.HasSuffix(file, ".jsonl") || !sameDir(filepath.Dir(filepath.Dir(file)), sessions) {
		return Session{}, fmt.Errorf("pi: %w: %q is not a .jsonl file directly in a folder of %s", ErrOutsideSessions, file, sessions)
	}
	st, name := newStore(cfg.PiHome, filepath.Base(filepath.Dir(file))), filepath.Base(file)
	// The file as Pi's home names it, which Follow watches.
	s := Session{Dir: dir, File: filepath.Join(st.dir, name), store: st, name: name}
	ok, h, err := st.present(name)
	switch {
	case !ok && err == nil:
		return s, nil
	case errors.Is(err, errNoHeader):
		return s, nil // Pi may be writing it
	case err != nil:
		return Session{}, fmt.Errorf("pi: %s: %w", file, err)
	case !repo.Contains(h.CWD):
		return Session{}, fmt.Errorf("pi: %w: session %s (%s) ran in %q, outside %q", ErrOutsideCheckout, h.ID, file, h.CWD, cfg.Repo)
	}
	s.ID, s.CWD = h.ID, h.CWD
	return s, nil
}

// sameDir reports whether folders a and b are the same: the same path, or
// the same folder once links are resolved (Pi's home may be a link, and a
// session file given by its resolved path).
func sameDir(a, b string) bool {
	if a == b {
		return true
	}
	ra, err := filepath.EvalSymlinks(a)
	if err != nil {
		return false
	}
	rb, err := filepath.EvalSymlinks(b)
	return err == nil && ra == rb
}

// Locate finds the session of the checkout whose header ID is id or, if
// none is, the one whose ID starts with id: in the session folders named
// after the checkout root and its folders, a file whose header cwd is the
// checkout root or a folder inside it. If several files have the ID, the
// newest written is used. It refuses, each with its own error, an invalid
// ID, an unknown session and a prefix of several sessions' IDs; symbolic
// links are skipped.
func Locate(cfg Config, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !sessionIDPattern.MatchString(id) {
		return Session{}, fmt.Errorf("pi: %q is %w", id, ErrInvalidID)
	}
	files, err := scan(cfg, true)
	if err != nil {
		return Session{}, err
	}
	hs := sessionfiles.NewHeaders(readHeader)
	defer hs.Close()
	m, err := sessionfiles.Locate(files, hs, inCheckout(cfg), id)
	switch {
	case errors.Is(err, sessionfiles.ErrUnknown):
		return Session{}, fmt.Errorf("pi: %w %s in the session folders of %s (see 'entire stream list')", ErrUnknownSession, id, cfg.Repo)
	case err != nil:
		return Session{}, fmt.Errorf("pi: %w: %w; use a longer prefix (see 'entire stream list')", ErrAmbiguousID, err)
	}
	st := newStore(cfg.PiHome, filepath.Base(m.File.Store.Dir))
	return Session{ID: m.Header.ID, Dir: filepath.Clean(m.Header.CWD), CWD: m.Header.CWD, File: m.File.Path(), store: st, name: m.File.Name}, nil
}

func inCheckout(cfg Config) func(header) bool {
	repo := sessionfiles.NewCheckout(cfg.Repo)
	return func(h header) bool { return repo.Contains(h.CWD) }
}

// List returns the checkout's sessions, newest first: the files of the
// session folders named after the checkout root and its folders whose
// header cwd is the checkout root or a folder inside it (the naming is
// lossy: /repo-other's folder shares /repo's prefix, and its sessions are
// left out). It lists at most 500 sessions, reading at most the newest
// 16 384 files' headers to find them; symbolic links are skipped.
func List(cfg Config) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	files, err := scan(cfg, false)
	if err != nil {
		return nil, err
	}
	hs := sessionfiles.NewHeaders(readHeader)
	defer hs.Close()
	var listed []Listed
	for _, f := range sessionfiles.List(files, hs, inCheckout(cfg)) {
		listed = append(listed, Listed{ID: f.Header.ID, File: f.File.Path(), Dir: f.Header.CWD, Modified: f.File.Info.ModTime(), Size: f.File.Info.Size()})
	}
	return listed, nil
}

// Latest is the session `pi --continue` run in dir (the checkout root or a
// folder inside it) continues: the most recently written file of dir's
// session folder (named after dir with its links resolved) whose header Pi
// accepts (findMostRecentSession). Its ID is "" if the header can't be read
// yet. Pi accepts any string ID: when that file's isn't a valid one (or
// its header otherwise can't be streamed) it is refused by name, wrapping
// ErrInvalidID, rather than skipped for an older one Pi would not resume.
// It wraps ErrUnknownSession when there is none, and ErrOutsideCheckout
// when dir is outside the checkout. Symbolic links are skipped.
func Latest(cfg Config, dir string) (Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return Listed{}, err
	}
	if !sessionfiles.NewCheckout(cfg.Repo).Contains(dir) {
		return Listed{}, fmt.Errorf("pi: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	st := newStore(cfg.PiHome, folderName(sessionfiles.Resolved(dir)))
	entries, err := st.fs.ReadDir()
	if errors.Is(err, fs.ErrNotExist) {
		return Listed{}, fmt.Errorf("pi: %w launched in %s (%s does not exist)", ErrUnknownSession, dir, st.dir)
	}
	if err != nil {
		return Listed{}, err
	}
	files := sessionfiles.Files(st.fs, entries)
	sessionfiles.NewestFirst(files)
	root, err := st.openRoot()
	if err != nil {
		return Listed{}, err
	}
	defer root.Close()
	for _, f := range files {
		id, ok := continuableIn(root, f.Name)
		if !ok {
			continue
		}
		file := f.Path()
		h, err := readHeader(root, f.Name)
		switch {
		case errors.Is(err, errBadHeader) && !sessionIDPattern.MatchString(id):
			// Pi takes any string ID, and an older file is not the one it
			// resumes: refuse this one by name.
			return Listed{}, fmt.Errorf("pi: pi --continue would resume %s, whose session ID %q is %w: entire stream pi can't stream it; resume another session with --session", file, id, ErrInvalidID)
		case errors.Is(err, errBadHeader):
			return Listed{}, fmt.Errorf("pi: pi --continue would resume %s: %w", file, err)
		}
		// With no complete header yet, its ID is read when followed.
		return Listed{ID: h.ID, File: file, Dir: dir, Modified: f.Info.ModTime(), Size: f.Info.Size()}, nil
	}
	return Listed{}, fmt.Errorf("pi: %w launched in %s (none in %s)", ErrUnknownSession, dir, st.dir)
}

// CheckSessionDir refuses a sessionDir setting in Pi's settings or dir's
// project settings (.pi/settings.json): Pi would write its sessions
// elsewhere. A missing settings file or one that isn't JSON is ignored, as
// Pi does.
func CheckSessionDir(cfg Config, dir string) error {
	if err := checkConfig(cfg); err != nil {
		return err
	}
	for _, path := range []string{filepath.Join(cfg.PiHome, "settings.json"), filepath.Join(dir, ".pi", "settings.json")} {
		data, err := readSettings(path)
		if err != nil {
			return err
		}
		var settings struct {
			SessionDir any `json:"sessionDir"`
		}
		if json.Unmarshal(data, &settings) != nil {
			continue
		}
		if value, ok := settings.SessionDir.(string); ok && value != "" {
			return fmt.Errorf("pi: %w in %s (%q): entire stream pi follows Pi's default session folders only; remove it to stream", ErrSessionDirSet, path, value)
		}
	}
	return nil
}

// readSettings reads settings file path, at most maxSettings bytes of it;
// a missing file is empty.
func readSettings(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // Pi's own settings files, only read
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pi: open Pi's settings: %w", err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSettings))
	if err != nil {
		return nil, fmt.Errorf("pi: read Pi's settings %s: %w", path, err)
	}
	return data, nil
}

// scan lists the session files of the folders named after the checkout
// root or a folder inside it (or a sibling sharing its prefix).
func scan(cfg Config, strict bool) ([]sessionfiles.File, error) {
	var prefixes []string
	for _, root := range sessionfiles.NewCheckout(cfg.Repo).Roots {
		prefixes = append(prefixes, strings.TrimSuffix(folderName(root), "--"))
	}
	files, err := sessionfiles.Scan(sessionfiles.NewStore(cfg.PiHome, sessionsFolder), func(name string) bool {
		return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(name, p) })
	}, strict)
	if err != nil {
		return nil, fmt.Errorf("pi: %w", err)
	}
	return files, nil
}
