package devin

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Why Expect, Locate or Latest refused a session. Each error wraps one of
// these, with what was found.
var (
	// ErrInvalidID: not a Devin session ID.
	ErrInvalidID = errors.New("not a valid Devin session ID")
	// ErrUnknownSession: Devin's database has no session of the ID (or, for
	// Latest, none that ran in the launch folder).
	ErrUnknownSession = errors.New("no such Devin session")
	// ErrOutsideCheckout: the session ran, or is launched, outside the
	// checkout.
	ErrOutsideCheckout = errors.New("the Devin session is not in this checkout")
	// ErrAmbiguous: two sessions are equally the latest.
	ErrAmbiguous = errors.New("can't tell which Devin session is the latest")
)

// maxListed bounds the sessions List and Unstreamed return, newest first.
const maxListed = 500

// storedSession is a row of Devin's sessions table.
type storedSession struct {
	id, dir string
	active  int64 // last_activity_at
	hidden  bool  // Devin leaves it out of its own list
	started bool  // it has a message
}

// Listed is a session List or Unstreamed found.
type Listed struct {
	ID       string
	Modified time.Time // its log's last write (List), or its last activity
	Size     int64     // its log's size, -1 without one
}

// sessions is every session in Devin's database, of any folder.
func (d *database) sessions(ctx context.Context) ([]storedSession, error) {
	rows, err := d.tx.QueryContext(ctx, `SELECT id, working_directory, last_activity_at, hidden <> 0, main_chain_id IS NOT NULL FROM sessions`)
	if err != nil {
		return nil, fmt.Errorf("list Devin's sessions: %w", err)
	}
	defer rows.Close()
	var all []storedSession
	for rows.Next() {
		var s storedSession
		if err := rows.Scan(&s.id, &s.dir, &s.active, &s.hidden, &s.started); err != nil {
			return nil, fmt.Errorf("list Devin's sessions: %w", err)
		}
		all = append(all, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list Devin's sessions: %w", err)
	}
	return all, nil
}

// storedSessions is every session Devin has: none before its first run
// created the database.
func storedSessions(ctx context.Context, cfg Config) ([]storedSession, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	if _, err := os.Stat(cfg.Database); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	db, err := openDatabase(ctx, cfg.Database)
	if err != nil {
		return nil, err
	}
	defer db.close()
	return db.sessions(ctx)
}

// activityOf is when each session was last active (Session.known).
func activityOf(all []storedSession) map[string]int64 {
	known := make(map[string]int64, len(all))
	for _, s := range all {
		known[s.id] = s.active
	}
	return known
}

// Expect is the new session about to be launched in dir (the checkout root
// or a folder inside it). Devin names a session itself, so Expect notes the
// sessions Devin has now, and Follow takes the one new session of dir.
func Expect(ctx context.Context, cfg Config, dir string) (Session, error) {
	all, err := storedSessions(ctx, cfg)
	if err != nil {
		return Session{}, fmt.Errorf("devin: %w", err)
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("devin: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	return Session{Dir: filepath.Clean(dir), known: activityOf(all)}, nil
}

// Locate finds session id, which must have run at the checkout root or
// inside it.
func Locate(ctx context.Context, cfg Config, id string) (Session, error) {
	if !ValidID(id) {
		return Session{}, fmt.Errorf("devin: %.40q is %w", id, ErrInvalidID)
	}
	all, err := storedSessions(ctx, cfg)
	if err != nil {
		return Session{}, fmt.Errorf("devin: %w", err)
	}
	i := slices.IndexFunc(all, func(s storedSession) bool { return s.id == id })
	if i < 0 {
		return Session{}, fmt.Errorf("devin: %w: %s is not in %s", ErrUnknownSession, id, cfg.Database)
	}
	if !newCheckout(cfg.Repo).contains(all[i].dir) {
		return Session{}, fmt.Errorf("devin: %w: session %s ran in %q, which isn't a folder of %q (it is outside it, gone, or in another repository inside it)", ErrOutsideCheckout, id, all[i].dir, cfg.Repo)
	}
	return Session{ID: id, Dir: all[i].dir, known: activityOf(all)}, nil
}

// Latest is the session last active of those that ran in dir. Devin's own
// --continue passes over one that is open elsewhere, which its database
// doesn't tell, so the caller resumes the session found by its ID. Two last
// active at the same time are refused with ErrAmbiguous.
func Latest(ctx context.Context, cfg Config, dir string) (Session, error) {
	all, err := storedSessions(ctx, cfg)
	if err != nil {
		return Session{}, fmt.Errorf("devin: %w", err)
	}
	inside := newCheckout(cfg.Repo)
	if !inside.contains(dir) {
		return Session{}, fmt.Errorf("devin: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	here := sameDir(dir)
	var found []storedSession
	for _, s := range all {
		if here(s.dir) && inside.contains(s.dir) && !s.hidden && s.started && ValidID(s.id) {
			found = append(found, s)
		}
	}
	slices.SortFunc(found, newestFirst)
	switch {
	case len(found) == 0:
		return Session{}, fmt.Errorf("devin: %w launched in %q", ErrUnknownSession, dir)
	case len(found) > 1 && found[0].active == found[1].active:
		return Session{}, fmt.Errorf("devin: %w in %q: %s and %s were last active at the same time", ErrAmbiguous, dir, found[0].id, found[1].id)
	}
	return Session{ID: found[0].id, Dir: found[0].dir, known: activityOf(all)}, nil
}

func newestFirst(a, b storedSession) int {
	return cmp.Or(cmp.Compare(b.active, a.active), strings.Compare(a.id, b.id))
}

// List returns the checkout's sessions that have a session log here (were
// streamed from it), newest first by the log's last write, at most 500: the
// log is what the stream reads, so its size is what the stream state's
// position counts. Devin's database isn't read, and no log is opened.
func List(repo string) ([]Listed, error) {
	entries, err := readLogDir(repo)
	if err != nil {
		return nil, fmt.Errorf("devin: the session logs: %w", err)
	}
	var listed []Listed
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), logName(""))
		if !ok || !ValidID(id) || !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue // removed meanwhile
		}
		listed = append(listed, Listed{ID: id, Modified: info.ModTime(), Size: info.Size()})
	}
	slices.SortFunc(listed, func(a, b Listed) int {
		return cmp.Or(b.Modified.Compare(a.Modified), strings.Compare(a.ID, b.ID))
	})
	return listed[:min(len(listed), maxListed)], nil
}

// Unstreamed returns the checkout's sessions in Devin's database that have no
// session log here, newest first by their last activity, at most 500.
func Unstreamed(ctx context.Context, cfg Config) ([]Listed, error) {
	all, err := storedSessions(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("devin: %w", err)
	}
	entries, err := readLogDir(cfg.Repo)
	if err != nil {
		return nil, fmt.Errorf("devin: the session logs: %w", err)
	}
	logged := make(map[string]bool, len(entries))
	for _, e := range entries {
		logged[e.Name()] = true
	}
	inside := newCheckout(cfg.Repo)
	slices.SortFunc(all, newestFirst)
	var listed []Listed
	for _, s := range all {
		if len(listed) == maxListed {
			break
		}
		if s.hidden || !s.started || !ValidID(s.id) || logged[logName(s.id)] || !inside.contains(s.dir) {
			continue
		}
		listed = append(listed, Listed{ID: s.id, Modified: timeOf(s.active), Size: -1})
	}
	return listed, nil
}

// timeOf is a time in Devin's database. Those of messages are in seconds;
// those of sessions were not recorded, so one that would be past the year
// 5000 in seconds is taken as milliseconds.
func timeOf(n int64) time.Time {
	const year5000 = 95617584000
	if n > year5000 {
		return time.UnixMilli(n)
	}
	return time.Unix(n, 0)
}

// sameDir matches the directories naming dir: as given or with its links
// resolved.
func sameDir(dir string) func(string) bool {
	dir = filepath.Clean(dir)
	resolved := physical(dir)
	return func(d string) bool {
		d = filepath.Clean(d)
		return d == dir || d == resolved
	}
}

// physical is dir with its links resolved, or as is when it can't be.
func physical(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

// gitEntry is what a git repository's top folder has: a folder, or, in a
// submodule or a linked worktree, a file.
const gitEntry = ".git"

// checkout is the directory tree the sessions must have run in: the checkout
// root, links resolved, "" when it can't be.
type checkout struct{ root string }

func newCheckout(repo string) checkout {
	root, err := filepath.EvalSymlinks(repo)
	if err != nil {
		root = ""
	}
	return checkout{root: root}
}

// contains reports whether dir is a folder of the checkout: there, absolute,
// at its root or inside it once links are resolved, and not in another
// repository inside it (a nested one, a submodule or a linked worktree).
func (c checkout) contains(dir string) bool {
	if c.root == "" || !filepath.IsAbs(dir) {
		return false
	}
	dir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(c.root, dir)
	if err != nil || !filepath.IsLocal(rel) {
		return false
	}
	for ; rel != "."; rel = filepath.Dir(rel) {
		if _, err := os.Lstat(filepath.Join(c.root, rel, gitEntry)); !errors.Is(err, fs.ErrNotExist) {
			return false // there, or it can't be told
		}
	}
	return true
}
