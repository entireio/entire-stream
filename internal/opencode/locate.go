package opencode

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Why Expect, Locate or Latest refused a session. Each error wraps one of
// these, with what was found.
var (
	// ErrInvalidID: not an OpenCode session ID.
	ErrInvalidID = errors.New("not a valid OpenCode session ID")
	// ErrUnknownSession: OpenCode lists no session of the ID in this
	// repository (or, for Latest, none in the launch folder).
	ErrUnknownSession = errors.New("no such OpenCode session")
	// ErrOutsideCheckout: the session ran, or is launched, outside the
	// checkout.
	ErrOutsideCheckout = errors.New("the OpenCode session is not in this checkout")
)

// maxListed bounds the sessions List returns, newest first.
const maxListed = 500

// Expect is the new session about to be launched in dir (the checkout root
// or a folder inside it). OpenCode names it when it creates it (at the
// first prompt), so Expect notes the sessions OpenCode has now, and Follow
// takes the one new session of dir.
func Expect(ctx context.Context, cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("opencode: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	all, err := sessions(ctx, cfg)
	if err != nil {
		return Session{}, fmt.Errorf("opencode: %w", err)
	}
	known := make(map[string]bool, len(all))
	for _, s := range all {
		known[s.ID] = true
	}
	return Session{Dir: filepath.Clean(dir), known: known, found: true}, nil
}

// Locate finds session id of the checkout: a top-level session OpenCode
// lists in this repository whose directory is the checkout root or inside
// it.
func Locate(ctx context.Context, cfg Config, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("opencode: %q is %w", id, ErrInvalidID)
	}
	all, err := sessions(ctx, cfg)
	if err != nil {
		return Session{}, fmt.Errorf("opencode: %w", err)
	}
	i := slices.IndexFunc(all, func(s listedSession) bool { return s.ID == id })
	if i < 0 {
		return Session{}, fmt.Errorf("opencode: %w %s in this repository (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", ErrUnknownSession, id)
	}
	if !newCheckout(cfg.Repo).contains(all[i].Directory) {
		return Session{}, fmt.Errorf("opencode: %w: session %s ran in %s, outside %q", ErrOutsideCheckout, id, all[i].Directory, cfg.Repo)
	}
	return Session{ID: id, Dir: all[i].Directory, found: true}, nil
}

// Latest is the newest (last updated) top-level session that ran in dir,
// what `entire stream opencode -- --continue` resumes there. Equal times go
// to the smaller ID. It wraps ErrUnknownSession when there is none.
func Latest(ctx context.Context, cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("opencode: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	all, err := sessions(ctx, cfg)
	if err != nil {
		return Session{}, fmt.Errorf("opencode: %w", err)
	}
	here := sameDir(dir)
	var best *listedSession
	for i := range all {
		s := &all[i]
		if here(s.Directory) && (best == nil || s.Updated > best.Updated || s.Updated == best.Updated && s.ID < best.ID) {
			best = s
		}
	}
	if best == nil {
		return Session{}, fmt.Errorf("opencode: %w launched in %s", ErrUnknownSession, dir)
	}
	return Session{ID: best.ID, Dir: best.Directory, found: true}, nil
}

// Sessions is the checkout's top-level sessions as OpenCode lists them
// (`opencode session list`, run in the checkout, as Locate reads it):
// those whose directory is the checkout root or inside it, newest first by
// OpenCode's last update, at most maxListed. Unlike List, it runs opencode,
// and it finds the sessions never streamed, which have no log; their size
// is unknown (-1).
func Sessions(ctx context.Context, cfg Config) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	all, err := sessions(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("opencode: %w", err)
	}
	in := newCheckout(cfg.Repo)
	var listed []Listed
	for _, s := range all {
		if in.contains(s.Directory) {
			listed = append(listed, Listed{ID: s.ID, Modified: time.UnixMilli(s.Updated), Size: -1})
		}
	}
	slices.SortFunc(listed, func(a, b Listed) int {
		return cmp.Or(b.Modified.Compare(a.Modified), strings.Compare(a.ID, b.ID))
	})
	return listed[:min(len(listed), maxListed)], nil
}

// List returns the checkout's sessions that have a session log here
// (were streamed from it), newest first by the log's last write, at most
// 500: the log is what the stream reads, so its size is what the stream
// state's position counts. Nothing of OpenCode runs, and no log is opened.
// No log folder is no sessions.
func List(repo string) ([]Listed, error) {
	entries, err := readLogDir(repo)
	if err != nil {
		return nil, fmt.Errorf("opencode: the session logs: %w", err)
	}
	failed := map[string]bool{}
	for _, e := range entries {
		if id, ok := strings.CutSuffix(e.Name(), failedName("")); ok && e.Type().IsRegular() {
			failed[id] = true
		}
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
		listed = append(listed, Listed{ID: id, Modified: info.ModTime(), Size: info.Size(), ExportFailed: failed[id]})
	}
	slices.SortFunc(listed, func(a, b Listed) int {
		return cmp.Or(b.Modified.Compare(a.Modified), strings.Compare(a.ID, b.ID))
	})
	return listed[:min(len(listed), maxListed)], nil
}

// sameDir matches the directories naming dir: as given or with its links
// resolved (OpenCode records its working directory, links resolved).
func sameDir(dir string) func(string) bool {
	dir = filepath.Clean(dir)
	resolved := physical(dir)
	return func(d string) bool { return d == dir || d == resolved }
}

// physical is dir with its links resolved, or as is when it can't be.
func physical(dir string) string {
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

// checkout is the directory tree OpenCode sessions must have run in: the
// checkout root as configured and, if it differs, with links resolved.
type checkout struct{ roots []string }

func newCheckout(repo string) checkout {
	clean := filepath.Clean(repo)
	c := checkout{roots: []string{clean}}
	if resolved := physical(clean); resolved != clean {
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
