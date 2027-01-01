package grok

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
)

// Why Expect, Locate or Latest refused a session. Each error wraps one of
// these, with what was found.
var (
	// ErrInvalidID: not a UUID, so not a Grok session ID (maybe a title).
	ErrInvalidID = errors.New("not a Grok session ID")
	// ErrUnknownSession: the checkout has no such session.
	ErrUnknownSession = errors.New("no such Grok session in this checkout")
	// ErrSubagent: the session is a subagent's.
	ErrSubagent = errors.New("it is a subagent's session, which is not streamed on its own")
	// ErrLongPath: Grok shortens the folder's name in a way that can't be
	// predicted before the session exists.
	ErrLongPath = errors.New("the folder's path is too long to find a new Grok session in")
)

const (
	// maxEntries bounds the groups read, and the sessions of each.
	maxEntries = 1 << 14
	// maxListed bounds the sessions List returns.
	maxListed = 500
)

// Expect is the new session Grok is about to start in dir (the checkout root
// or a folder inside it) with --session-id id.
func Expect(cfg Config, dir, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("grok: %q is %w: pass a UUID", id, ErrInvalidID)
	}
	if !within(cfg.Repo, dir) {
		return Session{}, fmt.Errorf("grok: %q is not inside %q", dir, cfg.Repo)
	}
	if cfg.Launch == 2 {
		return expectHost(cfg, dir, id)
	}
	group := groupName(dir)
	if len(group) > maxGroupName {
		return Session{}, fmt.Errorf("grok: %w: start grok, then stream it with 'entire stream attach grok:<session-id>'", ErrLongPath)
	}
	return session(sessionsPlace(cfg).child(group).child(id), id, resolved(dir)), nil
}

func session(p place, id, cwd string) Session {
	return Session{ID: id, CWD: cwd, File: p.path(updatesFile), place: p, name: updatesFile}
}

func sessionsPlace(cfg Config) place { return place{cfg.Home, []string{sessionsFolder}} }

// Locate finds session id among those that ran in the checkout. It refuses a
// title, an unknown session and a subagent's. Of a session both Grok 1 and
// Grok 2 wrote, it is the one the Grok about to be launched writes, or with
// none launched the one written last.
func Locate(cfg Config, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("grok: %q is %w: pass the ID, not the title (see 'entire stream list --unstreamed')", id, ErrInvalidID)
	}
	var copies []found
	groups, err := groups(cfg)
	if err != nil {
		return Session{}, err
	}
	for _, group := range groups {
		f, ok, err := foundIn(cfg, group, id)
		if err != nil {
			return Session{}, fmt.Errorf("grok: session %s: %w", id, err)
		}
		if ok {
			copies = append(copies, f)
		}
	}
	var projects []place
	if cfg.Launch != 1 {
		if projects, err = hostProjects(cfg); err != nil {
			return Session{}, err
		}
	}
	for _, project := range projects {
		f, ok, err := foundHost(cfg, project, id)
		if err != nil {
			return Session{}, fmt.Errorf("grok: session %s: %w", id, err)
		}
		if ok {
			copies = append(copies, f)
		}
	}
	if len(copies) == 0 {
		return Session{}, fmt.Errorf("grok: %w: %s (see 'entire stream list --unstreamed')", ErrUnknownSession, id)
	}
	slices.SortFunc(copies, newestFirst)
	return launched(cfg, copies[0].Session)
}

// launched is s as the grok about to be launched writes it.
func launched(cfg Config, s Session) (Session, error) {
	if cfg.Launch == 2 && !s.grok2 {
		return expectHost(cfg, s.CWD, s.ID)
	}
	return s, nil
}

// Latest is the session grok --continue resumes in dir: the most recently
// written one that ran there.
func Latest(cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	all, err := scan(cfg)
	if err != nil {
		return Session{}, err
	}
	for _, f := range all {
		if (cfg.Launch != 1 || !f.grok2) && resolved(f.CWD) == resolved(dir) {
			return launched(cfg, f.Session)
		}
	}
	return Session{}, fmt.Errorf("grok: %w: none ran in %s", ErrUnknownSession, dir)
}

// List returns the sessions that ran in the checkout, newest first, at most
// maxListed of them; subagents' are left out.
func List(cfg Config) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	all, err := scan(cfg)
	if err != nil {
		return nil, err
	}
	var listed []Listed
	seen := map[string]bool{}
	for _, f := range all {
		if len(listed) >= maxListed {
			break
		}
		if !seen[f.ID] {
			seen[f.ID] = true
			listed = append(listed, Listed{ID: f.ID, Modified: f.info.ModTime(), Size: f.info.Size()})
		}
	}
	return listed, nil
}

// found is a user's session that ran in the checkout, and its file.
type found struct {
	Session

	info fs.FileInfo
}

func newestFirst(a, b found) int {
	return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.ID, b.ID))
}

// foundIn is Grok 1's session id in group, if it is there and ran in the
// checkout.
func foundIn(cfg Config, group place, id string) (found, bool, error) {
	p := group.child(id)
	info, ok, err := p.stat(updatesFile)
	if err != nil || !ok {
		return found{}, false, err
	}
	s, err := p.summary()
	switch {
	case err != nil:
		return found{}, false, err
	case s.Kind == kindSubagent:
		return found{}, false, ErrSubagent
	}
	return found{session(p, id, s.Info.CWD), info}, within(cfg.Repo, s.Info.CWD), nil
}

// scan is the sessions that ran in the checkout, newest first. One that both
// Grok 1 and Grok 2 wrote is there twice.
func scan(cfg Config) ([]found, error) {
	groups, err := groups(cfg)
	if err != nil {
		return nil, err
	}
	all, err := scanHost(cfg)
	if err != nil {
		return nil, err
	}
	for _, group := range groups {
		ids, _, err := group.folders()
		if err != nil {
			return nil, fmt.Errorf("grok: %w", err)
		}
		for _, id := range ids {
			if !ValidID(id) {
				continue
			}
			if f, ok, err := foundIn(cfg, group, id); err == nil && ok {
				all = append(all, f)
			}
		}
	}
	slices.SortFunc(all, newestFirst)
	return all, nil
}

// groups is the groups of the folders in the checkout. A missing home or
// sessions folder has none.
func groups(cfg Config) ([]place, error) {
	sessions := sessionsPlace(cfg)
	names, more, err := sessions.folders()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("grok: %w", err)
	}
	if more {
		return nil, fmt.Errorf("grok: %s has more than %d entries; not searching them", filepath.Join(cfg.Home, sessionsFolder), maxEntries)
	}
	var in []place
	for _, name := range names {
		group := sessions.child(name)
		dir, err := url.PathUnescape(name)
		if err != nil || !filepath.IsAbs(dir) { // a shortened name
			data, err := group.readSmall(groupPathFile)
			if err != nil {
				continue
			}
			dir = strings.TrimSpace(string(data))
		}
		if within(cfg.Repo, dir) {
			in = append(in, group)
		}
	}
	return in, nil
}

// within reports whether dir is the checkout root or inside it, as given or
// with the root's links resolved.
func within(repo, dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	return slices.ContainsFunc([]string{filepath.Clean(repo), resolved(repo)}, func(root string) bool {
		rel, err := filepath.Rel(root, filepath.Clean(dir))
		return err == nil && filepath.IsLocal(rel)
	})
}
