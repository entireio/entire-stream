package droid

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Why Expect, Locate or Latest refused a session. Each error wraps one of
// these (or ErrNotRegular), with what was found.
var (
	// ErrInvalidID: not a Droid session ID or ID prefix.
	ErrInvalidID = errors.New("not a valid Droid session ID")
	// ErrUnknownSession: none of the checkout's session files has the ID
	// (or, for Latest, none is in the launch folder's session folder).
	ErrUnknownSession = errors.New("no such Droid session")
	// ErrAmbiguousID: the ID is a prefix of several sessions' IDs.
	ErrAmbiguousID = errors.New("the ID prefix matches several Droid sessions")
	// ErrOutsideCheckout: the session is launched outside the checkout.
	ErrOutsideCheckout = errors.New("the Droid session is not in this checkout")
)

const (
	// maxFolders bounds the session folders scanned: those of the checkout
	// root and its folders (and of siblings sharing its prefix).
	maxFolders = 256
	// maxFolderFiles bounds the entries read from one folder.
	maxFolderFiles = 1 << 14
	// maxListed bounds the sessions List returns.
	maxListed = 500
	// maxHeaders bounds the headers List reads, newest first of the files
	// scanned, to find them.
	maxHeaders = 1 << 14
)

// Expect is the new session Droid is about to start in dir (the checkout
// root or a folder inside it): Droid names its file itself, so Follow finds
// it as the first new session file of dir's session folder (named after dir
// with its links resolved, as Droid's process.cwd() is) that is not a
// Worker's and ran in dir. Expect notes the folder's files before launch,
// so it must be called before Droid starts.
func Expect(cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("droid: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	st := newStore(cfg.Home, folderName(droidCWD(dir)))
	entries, err := st.readDir()
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return Session{}, err
	case len(entries) > maxFolderFiles:
		return Session{}, fmt.Errorf("droid: session folder %s has more than %d entries", st.dir, maxFolderFiles)
	}
	before := map[string]bool{}
	for _, e := range entries {
		before[e.Name()] = true
	}
	return Session{Dir: dir, store: st, before: before}, nil
}

// Locate finds the session of the checkout whose header ID is id or, if
// none is, the one whose ID starts with id: in the session folders named
// after the checkout root and its folders, a file that is not a Worker's
// whose header cwd is the checkout root or a folder inside it. If several
// files have the ID, the newest written is used. It refuses, each with its
// own error, an invalid ID, an unknown session and a prefix of several
// sessions' IDs; symbolic links are skipped.
func Locate(cfg Config, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("droid: %q is %w", id, ErrInvalidID)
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
		if err != nil || h.worker() || !repo.contains(h.CWD) {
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
		return Session{}, fmt.Errorf("droid: %w %s in the session folders of %s (see 'entire stream list')", ErrUnknownSession, id, cfg.Repo)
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
		return Session{}, fmt.Errorf("droid: %w: %s matches %s; use a longer prefix (see 'entire stream list')", ErrAmbiguousID, id, shown)
	}
	m := slices.MaxFunc(matches, func(a, b found) int { return a.file.info.ModTime().Compare(b.file.info.ModTime()) })
	return session(m.file, m.header, filepath.Clean(m.header.CWD)), nil
}

func session(f sessionFile, h header, dir string) Session {
	return Session{ID: h.ID, Dir: dir, CWD: h.CWD, File: filepath.Join(f.store.dir, f.name), store: f.store, name: f.name}
}

// Latest is the session `droid --resume --last` run in dir (the checkout
// root or a folder inside it) resumes: the most recently written session
// file of dir's session folder that is not a Worker's. It wraps
// ErrUnknownSession when there is none, and ErrOutsideCheckout when dir is
// outside the checkout. Symbolic links are skipped.
func Latest(cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	repo := newCheckout(cfg.Repo)
	if !repo.contains(dir) {
		return Session{}, fmt.Errorf("droid: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	st := newStore(cfg.Home, folderName(droidCWD(dir)))
	entries, err := st.readDir()
	if errors.Is(err, fs.ErrNotExist) {
		return Session{}, fmt.Errorf("droid: %w launched in %s (%s does not exist)", ErrUnknownSession, dir, st.dir)
	}
	if err != nil {
		return Session{}, err
	}
	files := sessionFiles(st, entries)
	newestFirst(files)
	var hs headers
	defer hs.close()
	for _, f := range files {
		h, err := hs.read(f)
		if err != nil || h.worker() || !repo.contains(h.CWD) {
			continue
		}
		return session(f, h, dir), nil
	}
	return Session{}, fmt.Errorf("droid: %w launched in %s (none in %s)", ErrUnknownSession, dir, st.dir)
}

// List returns the checkout's sessions, newest first: the files of the
// session folders named after the checkout root and its folders that are
// not Workers' and whose header cwd is the checkout root or a folder inside
// it. It lists at most 500 sessions. It reads the first 16 384 entries of
// each folder in directory order, not the newest (Droid writes an
// <id>.settings.json beside each session, so about 8 000 sessions; see
// follow-up 49), then at most the newest 16 384 of their files' headers;
// symbolic links are skipped.
func List(cfg Config) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	files, err := scan(cfg, false)
	if err != nil {
		return nil, err
	}
	newestFirst(files)
	repo := newCheckout(cfg.Repo)
	var listed []Listed
	var hs headers
	defer hs.close()
	for i, f := range files {
		if i >= maxHeaders || len(listed) >= maxListed {
			break
		}
		h, err := hs.read(f)
		if err != nil || h.worker() || !repo.contains(h.CWD) {
			continue
		}
		listed = append(listed, Listed{ID: h.ID, File: filepath.Join(f.store.dir, f.name), Dir: h.CWD, Modified: f.info.ModTime(), Size: f.info.Size()})
	}
	return listed, nil
}

func newestFirst(files []sessionFile) {
	slices.SortFunc(files, func(a, b sessionFile) int {
		return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.name, b.name))
	})
}

// scan lists the session files of the folders named, by Droid's rule or
// the Entire CLI's, after the checkout root or a folder inside it (or a
// sibling sharing its prefix). A missing home or sessions folder has none.
// Past maxFolders folders, or maxFolderFiles entries in one, it fails when
// strict and stops there otherwise.
func scan(cfg Config, strict bool) ([]sessionFile, error) {
	folders, err := sessionFolders(cfg.Home)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(folders) > maxFolderFiles && strict {
		return nil, fmt.Errorf("droid: %s has more than %d entries; not searching them", filepath.Join(cfg.Home, factoryFolder, sessionsFolder), maxFolderFiles)
	}
	var prefixes []string
	for _, root := range newCheckout(cfg.Repo).roots {
		prefixes = append(prefixes, folderName(root), cliFolderName(root))
	}
	var files []sessionFile
	matched := 0
	for _, e := range folders[:min(len(folders), maxFolderFiles)] {
		if !e.IsDir() || !slices.ContainsFunc(prefixes, func(p string) bool { return folderUnder(e.Name(), p) }) {
			continue
		}
		if matched++; matched > maxFolders {
			if strict {
				return nil, fmt.Errorf("droid: more than %d session folders match the checkout", maxFolders)
			}
			break
		}
		st := newStore(cfg.Home, e.Name())
		entries, err := st.readDir()
		if err != nil {
			return nil, err
		}
		if len(entries) > maxFolderFiles {
			if strict {
				return nil, fmt.Errorf("droid: session folder %s has more than %d entries", st.dir, maxFolderFiles)
			}
			entries = entries[:maxFolderFiles]
		}
		files = append(files, sessionFiles(st, entries)...)
	}
	return files, nil
}

// folderUnder reports whether session folder name is named after the
// folder prefix is named after, or one inside it (or a sibling sharing its
// prefix): prefix followed by nothing or a -. A folder only starting with
// it (/a/repo2's for /a/repo) is not, so a short checkout path doesn't
// match every folder; the header's cwd is checked anyway.
func folderUnder(name, prefix string) bool {
	rest, ok := strings.CutPrefix(name, prefix)
	return ok && (rest == "" || rest[0] == '-' || strings.HasSuffix(prefix, "-"))
}

// sessionFolders lists the entries of <home>/.factory/sessions, at most
// maxFolderFiles+1 of them.
func sessionFolders(home string) ([]fs.DirEntry, error) {
	root, err := os.OpenRoot(filepath.Join(home, factoryFolder))
	if err != nil {
		return nil, fmt.Errorf("open Droid's home: %w", err)
	}
	sessions, err := localfs.Child(root, sessionsFolder)
	_ = root.Close()
	if err != nil {
		return nil, fmt.Errorf("open Droid's sessions folder: %w", err)
	}
	defer sessions.Close()
	return readDir(sessions, filepath.Join(home, factoryFolder, sessionsFolder), maxFolderFiles)
}

// droidCWD is the cwd Droid reports when launched in dir: process.cwd(),
// which has its links resolved. It names Droid's session folder. dir is
// returned as is when it can't be resolved.
func droidCWD(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

// checkout is the directory tree Droid sessions must have run in: the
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
