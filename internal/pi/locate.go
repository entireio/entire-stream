package pi

import (
	"cmp"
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

	"github.com/entireio/entire-stream/internal/localfs"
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

const (
	// maxFolders bounds the session folders scanned: those of the checkout
	// root and its folders (and of siblings sharing its prefix).
	maxFolders = 256
	// maxFolderFiles bounds the entries read from one folder.
	maxFolderFiles = 1 << 14
	// maxListed bounds the sessions List returns, newest first.
	maxListed = 500
	// maxHeaders bounds the headers List reads, newest first, to find them:
	// files of siblings sharing the checkout's prefix are read, then left
	// out, without counting toward maxListed.
	maxHeaders = 1 << 14
	// maxSettings bounds reading a settings file.
	maxSettings = 1 << 20
)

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
	repo := newCheckout(cfg.Repo)
	if !repo.contains(dir) {
		return Session{}, fmt.Errorf("pi: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	if file == "" {
		name, err := newSessionFile(time.Now())
		if err != nil {
			return Session{}, err
		}
		st := newStore(cfg.PiHome, folderName(piCWD(dir)))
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
	case !repo.contains(h.CWD):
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
	type found struct {
		file   sessionFile
		header header
	}
	var exact, prefixed []found
	repo := newCheckout(cfg.Repo)
	var hs headers
	defer hs.close()
	for _, f := range files {
		h, err := hs.read(f)
		if err != nil || !repo.contains(h.CWD) {
			continue
		}
		switch {
		case h.ID == id:
			exact = append(exact, found{f, h})
		case strings.HasPrefix(h.ID, id):
			prefixed = append(prefixed, found{f, h})
		}
	}
	matches := exact
	if len(matches) == 0 {
		matches = prefixed
	}
	if len(matches) == 0 {
		return Session{}, fmt.Errorf("pi: %w %s in the session folders of %s (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", ErrUnknownSession, id, cfg.Repo)
	}
	var ids []string
	for _, m := range matches {
		if !slices.Contains(ids, m.header.ID) {
			ids = append(ids, m.header.ID)
		}
	}
	if len(ids) > 1 {
		slices.Sort(ids)
		shown := strings.Join(ids[:min(len(ids), 5)], ", ")
		if len(ids) > 5 {
			shown += ", …"
		}
		return Session{}, fmt.Errorf("pi: %w: %s matches %s; use a longer prefix (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", ErrAmbiguousID, id, shown)
	}
	m := slices.MaxFunc(matches, func(a, b found) int { return a.file.info.ModTime().Compare(b.file.info.ModTime()) })
	return Session{
		ID:    m.header.ID,
		Dir:   filepath.Clean(m.header.CWD),
		CWD:   m.header.CWD,
		File:  filepath.Join(m.file.store.dir, m.file.name),
		store: m.file.store,
		name:  m.file.name,
	}, nil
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
	slices.SortFunc(files, func(a, b sessionFile) int {
		return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.name, b.name))
	})
	repo := newCheckout(cfg.Repo)
	var listed []Listed
	var hs headers
	defer hs.close()
	for i, f := range files {
		if i >= maxHeaders || len(listed) >= maxListed {
			break
		}
		h, err := hs.read(f)
		if err != nil || !repo.contains(h.CWD) {
			continue
		}
		listed = append(listed, Listed{ID: h.ID, File: filepath.Join(f.store.dir, f.name), Dir: h.CWD, Modified: f.info.ModTime(), Size: f.info.Size()})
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
	if !newCheckout(cfg.Repo).contains(dir) {
		return Listed{}, fmt.Errorf("pi: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	st := newStore(cfg.PiHome, folderName(piCWD(dir)))
	entries, err := st.readDir(maxFolderFiles)
	if errors.Is(err, fs.ErrNotExist) {
		return Listed{}, fmt.Errorf("pi: %w launched in %s (%s does not exist)", ErrUnknownSession, dir, st.dir)
	}
	if err != nil {
		return Listed{}, err
	}
	files := sessionFiles(st, entries)
	slices.SortFunc(files, func(a, b sessionFile) int {
		return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.name, b.name))
	})
	root, err := st.openRoot()
	if err != nil {
		return Listed{}, err
	}
	defer root.Close()
	for _, f := range files {
		id, ok := continuableIn(root, f.name)
		if !ok {
			continue
		}
		file := filepath.Join(st.dir, f.name)
		h, err := readHeader(root, f.name)
		switch {
		case errors.Is(err, errBadHeader) && !sessionIDPattern.MatchString(id):
			// Pi takes any string ID, and an older file is not the one it
			// resumes: refuse this one by name.
			return Listed{}, fmt.Errorf("pi: pi --continue would resume %s, whose session ID %q is %w: entire stream pi can't stream it; resume another session with --session", file, id, ErrInvalidID)
		case errors.Is(err, errBadHeader):
			return Listed{}, fmt.Errorf("pi: pi --continue would resume %s: %w", file, err)
		}
		// With no complete header yet, its ID is read when followed.
		return Listed{ID: h.ID, File: file, Dir: dir, Modified: f.info.ModTime(), Size: f.info.Size()}, nil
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

// scan lists the session files of the folders named after the checkout
// root or a folder inside it (or a sibling sharing its prefix). A missing
// home or sessions folder has none. Past maxFolders folders, or
// maxFolderFiles entries in one, it fails when strict and stops there
// otherwise.
func scan(cfg Config, strict bool) ([]sessionFile, error) {
	folders, err := sessionFolders(cfg.PiHome)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	sessions := filepath.Join(cfg.PiHome, sessionsFolder)
	if len(folders) > maxFolderFiles && strict {
		return nil, fmt.Errorf("pi: %s has more than %d entries; not searching them", sessions, maxFolderFiles)
	}
	var prefixes []string
	for _, root := range newCheckout(cfg.Repo).roots {
		prefixes = append(prefixes, strings.TrimSuffix(folderName(root), "--"))
	}
	var files []sessionFile
	matched := 0
	for _, e := range folders[:min(len(folders), maxFolderFiles)] {
		if !e.IsDir() || !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(e.Name(), p) }) {
			continue
		}
		if matched++; matched > maxFolders {
			if strict {
				return nil, fmt.Errorf("pi: more than %d session folders match the checkout", maxFolders)
			}
			break
		}
		st := newStore(cfg.PiHome, e.Name())
		entries, err := st.readDir(maxFolderFiles)
		if err != nil {
			return nil, err
		}
		if len(entries) > maxFolderFiles {
			if strict {
				return nil, fmt.Errorf("pi: session folder %s has more than %d entries", st.dir, maxFolderFiles)
			}
			entries = entries[:maxFolderFiles]
		}
		files = append(files, sessionFiles(st, entries)...)
	}
	return files, nil
}

// sessionFolders lists the entries of <home>/sessions, at most
// maxFolderFiles+1 of them.
func sessionFolders(home string) ([]fs.DirEntry, error) {
	root, err := os.OpenRoot(home)
	if err != nil {
		return nil, fmt.Errorf("open Pi's home: %w", err)
	}
	sessions, err := localfs.Child(root, sessionsFolder)
	_ = root.Close()
	if err != nil {
		return nil, fmt.Errorf("open Pi's sessions folder: %w", err)
	}
	defer sessions.Close()
	return readDir(sessions, filepath.Join(home, sessionsFolder), maxFolderFiles)
}

// readDir lists s's entries, at most limit+1 of them, without following
// links.
func (s *store) readDir(limit int) ([]fs.DirEntry, error) {
	root, err := s.openRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return readDir(root, s.dir, limit)
}

// readDir lists root's entries (root is path), at most limit+1 of them.
func readDir(root *os.Root, path string, limit int) ([]fs.DirEntry, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open Pi session folder %s: %w", path, err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(limit + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list Pi session folder %s: %w", path, err)
	}
	return entries, nil
}

// piCWD is the cwd Pi reports when launched in dir: process.cwd(), which
// has its links resolved. It names Pi's session folder. dir is returned as
// is when it can't be resolved.
func piCWD(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

// checkout is the directory tree Pi sessions must have run in: the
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
