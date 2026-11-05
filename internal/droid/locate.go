package droid

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionfiles"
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
	if !sessionfiles.NewCheckout(cfg.Repo).Contains(dir) {
		return Session{}, fmt.Errorf("droid: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	st := newStore(cfg.Home, folderName(sessionfiles.Resolved(dir)))
	entries, err := st.readDir()
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return Session{}, err
	case len(entries) > sessionfiles.MaxFolderFiles:
		return Session{}, fmt.Errorf("droid: session folder %s has more than %d entries", st.dir, sessionfiles.MaxFolderFiles)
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
	hs := sessionfiles.NewHeaders(readHeader)
	defer hs.Close()
	m, err := sessionfiles.Locate(files, hs, userSession(cfg), id)
	switch {
	case errors.Is(err, sessionfiles.ErrUnknown):
		return Session{}, fmt.Errorf("droid: %w %s in the session folders of %s (see 'entire stream list')", ErrUnknownSession, id, cfg.Repo)
	case err != nil:
		return Session{}, fmt.Errorf("droid: %w: %w; use a longer prefix (see 'entire stream list')", ErrAmbiguousID, err)
	}
	return session(cfg, m.File, m.Header, filepath.Clean(m.Header.CWD)), nil
}

// userSession keeps the sessions of the checkout that are not Workers'.
func userSession(cfg Config) func(header) bool {
	repo := sessionfiles.NewCheckout(cfg.Repo)
	return func(h header) bool { return !h.worker() && repo.Contains(h.CWD) }
}

func session(cfg Config, f sessionfiles.File, h header, dir string) Session {
	st := newStore(cfg.Home, filepath.Base(f.Store.Dir))
	return Session{ID: h.ID, Dir: dir, CWD: h.CWD, File: f.Path(), store: st, name: f.Name}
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
	if !sessionfiles.NewCheckout(cfg.Repo).Contains(dir) {
		return Session{}, fmt.Errorf("droid: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	st := newStore(cfg.Home, folderName(sessionfiles.Resolved(dir)))
	entries, err := st.readDir()
	if errors.Is(err, fs.ErrNotExist) {
		return Session{}, fmt.Errorf("droid: %w launched in %s (%s does not exist)", ErrUnknownSession, dir, st.dir)
	}
	if err != nil {
		return Session{}, err
	}
	hs := sessionfiles.NewHeaders(readHeader)
	defer hs.Close()
	if found := sessionfiles.List(sessionfiles.Files(st.fs, entries), hs, userSession(cfg)); len(found) > 0 {
		return session(cfg, found[0].File, found[0].Header, dir), nil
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
	hs := sessionfiles.NewHeaders(readHeader)
	defer hs.Close()
	var listed []Listed
	for _, f := range sessionfiles.List(files, hs, userSession(cfg)) {
		listed = append(listed, Listed{ID: f.Header.ID, File: f.File.Path(), Dir: f.Header.CWD, Modified: f.File.Info.ModTime(), Size: f.File.Info.Size()})
	}
	return listed, nil
}

// scan lists the session files of the folders named, by Droid's rule or
// the Entire CLI's, after the checkout root or a folder inside it (or a
// sibling sharing its prefix). A missing home or sessions folder has none.
// Past maxFolders folders, or maxFolderFiles entries in one, it fails when
// strict and stops there otherwise.
func scan(cfg Config, strict bool) ([]sessionfiles.File, error) {
	var prefixes []string
	for _, root := range sessionfiles.NewCheckout(cfg.Repo).Roots {
		prefixes = append(prefixes, folderName(root), cliFolderName(root))
	}
	files, err := sessionfiles.Scan(sessionfiles.NewStore(filepath.Join(cfg.Home, factoryFolder), sessionsFolder), func(name string) bool {
		return slices.ContainsFunc(prefixes, func(p string) bool { return folderUnder(name, p) })
	}, strict)
	if err != nil {
		return nil, fmt.Errorf("droid: %w", err)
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
