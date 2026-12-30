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
	group := groupName(dir)
	if len(group) > maxGroupName {
		return Session{}, fmt.Errorf("grok: %w: start grok, then stream it with 'entire stream attach grok:<session-id>'", ErrLongPath)
	}
	return session(sessionsPlace(cfg).child(group).child(id), id, resolved(dir)), nil
}

func session(p place, id, cwd string) Session {
	return Session{ID: id, CWD: cwd, File: p.path(updatesFile), place: p}
}

func sessionsPlace(cfg Config) place { return place{cfg.Home, []string{sessionsFolder}} }

// Locate finds session id among those that ran in the checkout. It refuses a
// title, an unknown session and a subagent's.
func Locate(cfg Config, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("grok: %q is %w: pass the ID, not the title (see 'entire stream list --unstreamed')", id, ErrInvalidID)
	}
	groups, err := groups(cfg)
	if err != nil {
		return Session{}, err
	}
	for _, group := range groups {
		p := group.child(id)
		if _, ok, err := p.stat(updatesFile); err != nil {
			return Session{}, fmt.Errorf("grok: session %s: %w", id, err)
		} else if !ok {
			continue
		}
		s, err := p.summary()
		if err != nil {
			return Session{}, fmt.Errorf("grok: session %s: %w", id, err)
		}
		if s.Kind == kindSubagent {
			return Session{}, fmt.Errorf("grok: session %s: %w", id, ErrSubagent)
		}
		if within(cfg.Repo, s.Info.CWD) {
			return session(p, id, s.Info.CWD), nil
		}
	}
	return Session{}, fmt.Errorf("grok: %w: %s (see 'entire stream list --unstreamed')", ErrUnknownSession, id)
}

// Latest is the session grok --continue resumes in dir: the most recently
// written one that ran there.
func Latest(cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	found, err := scan(cfg)
	if err != nil {
		return Session{}, err
	}
	for _, f := range found {
		if s, ok := f.user(cfg); ok && resolved(s.Info.CWD) == resolved(dir) {
			return session(f.place, f.id, s.Info.CWD), nil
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
	found, err := scan(cfg)
	if err != nil {
		return nil, err
	}
	var listed []Listed
	for _, f := range found {
		if len(listed) >= maxListed {
			break
		}
		if _, ok := f.user(cfg); ok {
			listed = append(listed, Listed{ID: f.id, Modified: f.info.ModTime(), Size: f.info.Size()})
		}
	}
	return listed, nil
}

// found is a session folder with an updates.jsonl.
type found struct {
	id    string
	place place
	info  fs.FileInfo
}

// user is the session's summary, if it is a user's session that ran in the
// checkout.
func (f found) user(cfg Config) (summary, bool) {
	s, err := f.place.summary()
	return s, err == nil && s.Kind != kindSubagent && within(cfg.Repo, s.Info.CWD)
}

// scan is the sessions in the checkout's groups, newest first.
func scan(cfg Config) ([]found, error) {
	groups, err := groups(cfg)
	if err != nil {
		return nil, err
	}
	var all []found
	for _, group := range groups {
		ids, _, err := group.folders(maxEntries)
		if err != nil {
			return nil, fmt.Errorf("grok: %w", err)
		}
		for _, id := range ids {
			if !ValidID(id) {
				continue
			}
			p := group.child(id)
			if info, ok, err := p.stat(updatesFile); err == nil && ok {
				all = append(all, found{id, p, info})
			}
		}
	}
	slices.SortFunc(all, func(a, b found) int {
		return cmp.Or(b.info.ModTime().Compare(a.info.ModTime()), strings.Compare(a.id, b.id))
	})
	return all, nil
}

// groups is the groups of the folders in the checkout. A missing home or
// sessions folder has none.
func groups(cfg Config) ([]place, error) {
	sessions := sessionsPlace(cfg)
	names, more, err := sessions.folders(maxEntries)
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
