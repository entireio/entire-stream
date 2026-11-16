package codex

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

const (
	// listLimit bounds the sessions List returns.
	listLimit = 200
	// maxListFiles bounds the saved sessions List and Latest read the
	// session_meta of.
	maxListFiles = 4000
)

// inCheckout reports whether dir (absolute) is the checkout root or inside
// it, comparing paths with links resolved where they exist.
func inCheckout(repo, dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	for _, root := range []string{filepath.Clean(repo), resolve(repo)} {
		for _, p := range []string{filepath.Clean(dir), resolve(dir)} {
			if rel, err := filepath.Rel(root, p); err == nil && filepath.IsLocal(rel) {
				return true
			}
		}
	}
	return false
}

// sameDir reports whether a and b are the same folder, as given or with
// their links resolved (Codex saves its cwd with links resolved).
func sameDir(a, b string) bool {
	return filepath.Clean(a) == filepath.Clean(b) || resolve(a) == resolve(b)
}

// Expect is the new session codex is about to start in dir (the checkout
// root or a folder inside it). Codex names its rollout itself, when the
// first prompt is sent, so Follow finds it as the first new rollout of the
// day folders from launch on whose session_meta names dir as its cwd and
// that isn't a sub-agent's or non-interactive. Expect notes the rollouts of
// today's and tomorrow's day folders, so it must be called just before
// codex starts.
func Expect(cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !inCheckout(cfg.Repo, dir) {
		return Session{}, fmt.Errorf("codex: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	now := time.Now()
	before := map[string]bool{}
	for _, day := range []string{dayFolder(now), dayFolder(now.AddDate(0, 0, 1))} {
		entries, err := readDayFolder(cfg.CodexHome, day)
		if err != nil {
			return Session{}, err
		}
		for _, e := range entries {
			before[day+"/"+e.Name()] = true
		}
	}
	return Session{Dir: filepath.Clean(dir), before: before, launched: now}, nil
}

// Resume is session id, which must have run in the checkout, for codex
// resume: its rollout, as LocateRollout finds it. Its Dir is the session's
// cwd.
func Resume(cfg Config, id string) (Session, error) {
	r, err := LocateRollout(cfg, id)
	if err != nil {
		return Session{}, err
	}
	return Session{ID: r.ID, Dir: filepath.Clean(r.CWD), rollout: r}, nil
}

// dayFolder is t's day folder below the sessions folder (y/m/d, local
// time, as Codex names them).
func dayFolder(t time.Time) string { return t.Format("2006/01/02") }

// readDayFolder lists day folder day of home's sessions folder, never
// through a link; a folder that doesn't exist has no entries.
func readDayFolder(home, day string) ([]fs.DirEntry, error) {
	root, err := os.OpenRoot(home)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("codex: open Codex's home: %w", err)
	}
	dir := root
	defer func() { _ = dir.Close() }()
	for _, part := range append([]string{rolloutsFolder}, strings.Split(day, "/")...) {
		child, err := localfs.Child(dir, part)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("codex: open Codex's sessions folder %s: %w", day, err)
		}
		_ = dir.Close()
		dir = child
	}
	return readEntries(dir, day)
}

// firstFileID is the session ID of a session's first rollout file
// (rollout-<time>-<id>.jsonl), or "" for any other name (a continuation, a
// compressed rollout, another file).
func firstFileID(name string) string {
	stem, ok := strings.CutSuffix(name, ".jsonl")
	if !ok || !strings.HasPrefix(name, "rollout-") || len(stem) < len("rollout-")+36 {
		return ""
	}
	if continuationOf(name) != "" {
		return ""
	}
	if id := stem[len(stem)-36:]; ValidID(id) {
		return id
	}
	return ""
}

// continuationOf is the session ID of a continuation file
// (rollout-<time>-<id>_<window>.jsonl), or "".
func continuationOf(name string) string {
	stem, ok := strings.CutSuffix(name, ".jsonl")
	if !ok || !strings.HasPrefix(name, "rollout-") {
		return ""
	}
	if i := strings.LastIndexByte(stem, '_'); i > 36 && ValidID(stem[i+1:]) && ValidID(stem[i-36:i]) {
		return stem[i-36 : i]
	}
	return ""
}

// List is the checkout's Codex sessions, newest first, from their saved
// rollouts in cfg.CodexHome: each first file (rollout-…-<id>.jsonl, not a
// continuation) whose session_meta says it ran in the checkout and isn't a
// sub-agent's or Codex's internal work (rolloutMeta.user), Updated the
// newest change of its files. It reads the newest
// maxListFiles rollouts at most, reporting when it stops there, and returns
// listLimit sessions at most.
func List(_ context.Context, cfg Config) ([]Listed, error) {
	return scanSessions(cfg, func(m rolloutMeta) bool { return m.user() && inCheckout(cfg.Repo, m.CWD) }, listLimit)
}

// Latest is the session `codex resume --last` run in dir resumes: the
// newest interactive session (cli or vscode, not a sub-agent's) whose cwd
// is dir, by the newest change of its files. ErrUnknownSession when there
// is none. Sessions Codex compressed are skipped (their session_meta isn't
// read), so a newer compressed one gives way to the newest plain one; the
// caller names the session it resumes.
func Latest(cfg Config, dir string) (Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return Listed{}, err
	}
	if !inCheckout(cfg.Repo, dir) {
		return Listed{}, fmt.Errorf("codex: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	found, err := scanSessions(cfg, func(m rolloutMeta) bool {
		return m.interactive() && inCheckout(cfg.Repo, m.CWD) && sameDir(m.CWD, dir)
	}, 1)
	if err != nil {
		return Listed{}, err
	}
	if len(found) == 0 {
		return Listed{}, fmt.Errorf("codex: %w: no Codex session in %s", ErrUnknownSession, printable(dir))
	}
	return found[0], nil
}

// scanSessions is the saved sessions keep accepts (sub-agents' never),
// newest change of their files first, limit at most. Sessions whose first
// file Codex compressed are left out.
func scanSessions(cfg Config, keep func(rolloutMeta) bool, limit int) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(cfg.CodexHome)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("codex: open Codex's home: %w", err)
	}
	defer root.Close()
	sessions, err := localfs.Child(root, rolloutsFolder)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("codex: open Codex's sessions folder: %w", err)
	}
	defer sessions.Close()
	type file struct {
		day, name, id string
		mod           time.Time
	}
	var firsts []file
	newest := map[string]time.Time{} // the newest change of each session's files
	keepAll := func(string, int) bool { return true }
	skipped := func(rel string) {
		cfg.report(fmt.Sprintf("Codex: the sessions folder %s has more than %d entries; its sessions aren't listed", printable(rel), maxRolloutEntries))
	}
	err = eachDayFolderPruned(sessions, keepAll, func(rel string, entries []fs.DirEntry) bool {
		for _, e := range entries {
			n := e.Name()
			if !e.Type().IsRegular() {
				continue
			}
			plain, zst := strings.CutSuffix(n, ".zst")
			id, first := continuationOf(plain), false
			if id == "" {
				id, first = firstFileID(plain), true
			}
			if id == "" {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}
			newest[id] = later(newest[id], info.ModTime())
			if first && !zst {
				firsts = append(firsts, file{day: rel, name: n, id: id})
			}
		}
		return true
	}, skipped)
	if err != nil {
		return nil, err
	}
	for i := range firsts {
		firsts[i].mod = newest[firsts[i].id]
	}
	slices.SortStableFunc(firsts, func(a, b file) int { return b.mod.Compare(a.mod) })
	if len(firsts) > maxListFiles {
		cfg.report(fmt.Sprintf("Codex: read the newest %d saved sessions of every folder only; older sessions of this checkout aren't shown", maxListFiles))
		firsts = firsts[:maxListFiles]
	}
	var out []Listed
	seen := map[string]bool{}
	for _, f := range firsts {
		meta, err := readRolloutMeta(cfg.CodexHome, f.day, f.name)
		if err != nil || meta.ID != f.id || seen[f.id] || meta.subagent() || !keep(meta) {
			continue
		}
		seen[f.id] = true
		out = append(out, Listed{ID: f.id, Dir: meta.CWD, Updated: f.mod})
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// later is the later of a and b.
func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
