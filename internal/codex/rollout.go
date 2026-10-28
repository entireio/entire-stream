package codex

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Rollout is a Codex session's saved rollout file, found by LocateRollout:
// what FollowRollout streams.
type Rollout struct {
	ID   string
	Path string // the rollout file, in a day folder of <CodexHome>/sessions
	CWD  string // session_meta's cwd
}

var (
	// ErrCompressed: Codex compressed the session's rollout (.jsonl.zst).
	ErrCompressed = errors.New("Codex compressed this inactive session; resume it in Codex to follow it") //nolint:staticcheck // Codex is a name
	// ErrSubagent: the rollout is a sub-agent's, streamed with its parent.
	ErrSubagent = errors.New("the Codex session is a sub-agent's")
	// errHeaderTooLarge: session_meta is longer than maxRolloutHeader.
	errHeaderTooLarge = errors.New("the Codex session's session_meta line is too large")
)

const (
	// rolloutsFolder is the folder of Codex's home holding the rollouts, in
	// year/month/day folders (local time).
	rolloutsFolder = "sessions"
	// maxRolloutHeader bounds reading a rollout's session_meta line (base
	// instructions make it tens of KB).
	maxRolloutHeader = 1 << 20
	// maxRolloutEntries bounds the entries read from one folder.
	maxRolloutEntries = 1 << 16
)

// LocateRollout finds session id's rollout in cfg.CodexHome: a regular file
// sessions/<y>/<m>/<d>/rollout-<time>-<id>.jsonl, found by its name (day
// folders are local time, so they aren't derived from the ID), whose
// session_meta line must name the session, in the checkout, and not a
// sub-agent. It refuses, each with its own error, an invalid ID, a session
// with no such file (ErrUnknownSession), one Codex compressed
// (ErrCompressed), one outside the checkout and a sub-agent's. Links are
// never followed: a symbolic link is not a rollout.
func LocateRollout(cfg Config, id string) (Rollout, error) {
	if err := checkConfig(cfg); err != nil {
		return Rollout{}, err
	}
	if !filepath.IsAbs(cfg.CodexHome) {
		return Rollout{}, errors.New("codex: Codex's home must be an absolute path")
	}
	if err := checkID(id); err != nil {
		return Rollout{}, fmt.Errorf("codex: %w", err)
	}
	day, name, compressed, err := findRollout(cfg.CodexHome, id)
	if err != nil {
		return Rollout{}, err
	}
	if name == "" {
		if compressed {
			return Rollout{}, fmt.Errorf("codex: session %s: %w", id, ErrCompressed)
		}
		return Rollout{}, fmt.Errorf("codex: %w %s in %s: not saved yet (Codex saves a session at its first prompt), or another CODEX_HOME", ErrUnknownSession, id, filepath.Join(cfg.CodexHome, rolloutsFolder))
	}
	path := filepath.Join(cfg.CodexHome, rolloutsFolder, day, name)
	meta, err := readRolloutMeta(cfg.CodexHome, day, name)
	if err != nil {
		return Rollout{}, fmt.Errorf("codex: %s: %w", path, err)
	}
	switch {
	case meta.ID != id:
		return Rollout{}, fmt.Errorf("codex: %s names session %q, not %s", path, meta.ID, id)
	case meta.subagent():
		return Rollout{}, fmt.Errorf("codex: %w: %s is streamed with its parent session", ErrSubagent, id)
	case !inCheckout(cfg.Repo, meta.CWD):
		return Rollout{}, fmt.Errorf("codex: %w: session %s ran in %q, outside %q", ErrOutsideCheckout, id, meta.CWD, cfg.Repo)
	}
	return Rollout{ID: id, Path: path, CWD: meta.CWD}, nil
}

// findRollout is the day folder (y/m/d, relative to the sessions folder)
// and name of id's rollout, its name "" when there is none; compressed
// reports a compressed one. A missing home or sessions folder has none.
func findRollout(home, id string) (day, name string, compressed bool, err error) {
	root, err := os.OpenRoot(home)
	if errors.Is(err, fs.ErrNotExist) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, fmt.Errorf("codex: open Codex's home: %w", err)
	}
	defer root.Close()
	sessions, err := localfs.Child(root, rolloutsFolder)
	if errors.Is(err, fs.ErrNotExist) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, fmt.Errorf("codex: open Codex's sessions folder: %w", err)
	}
	defer sessions.Close()
	plain, zst := "-"+id+".jsonl", "-"+id+".jsonl.zst"
	err = eachDayFolder(sessions, func(rel string, entries []fs.DirEntry) bool {
		for _, e := range entries {
			n := e.Name()
			if !strings.HasPrefix(n, "rollout-") || !e.Type().IsRegular() {
				continue
			}
			switch {
			case strings.HasSuffix(n, plain):
				day, name = rel, n
				return false
			case strings.HasSuffix(n, zst):
				compressed = true
			}
		}
		return true
	})
	return day, name, compressed, err
}

// eachDayFolder calls f with each y/m/d folder of sessions (real folders,
// not links) and its entries, until f returns false.
func eachDayFolder(sessions *os.Root, f func(rel string, entries []fs.DirEntry) bool) error {
	var walk func(dir *os.Root, rel string, depth int) (bool, error)
	walk = func(dir *os.Root, rel string, depth int) (bool, error) {
		entries, err := readEntries(dir, rel)
		if err != nil {
			return false, err
		}
		if depth == 3 {
			return f(rel, entries), nil
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			child, err := localfs.Child(dir, e.Name())
			if err != nil {
				continue // removed or replaced since listed
			}
			more, err := walk(child, filepath.Join(rel, e.Name()), depth+1)
			_ = child.Close()
			if err != nil || !more {
				return more, err
			}
		}
		return true, nil
	}
	_, err := walk(sessions, "", 0)
	return err
}

// readEntries lists dir's entries (rel names it in errors), refusing more
// than maxRolloutEntries.
func readEntries(dir *os.Root, rel string) ([]fs.DirEntry, error) {
	d, err := dir.Open(".")
	if err != nil {
		return nil, fmt.Errorf("codex: open Codex's sessions folder %s: %w", rel, err)
	}
	defer d.Close()
	entries, err := d.ReadDir(maxRolloutEntries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("codex: list Codex's sessions folder %s: %w", rel, err)
	}
	if len(entries) > maxRolloutEntries {
		return nil, fmt.Errorf("codex: Codex's sessions folder %s has more than %d entries; not searching it", rel, maxRolloutEntries)
	}
	return entries, nil
}

// rolloutMeta is the part of a rollout's session_meta payload LocateRollout
// reads.
type rolloutMeta struct {
	ID           string          `json:"id"`
	CWD          string          `json:"cwd"`
	ThreadSource string          `json:"thread_source"`
	Source       json.RawMessage `json:"source"`
}

// subagent reports whether the rollout is a sub-agent's: its thread_source
// is "subagent", or its source is an object with a subagent key. Rollouts
// write these in lower case (the daemon's Thread uses subAgent).
func (m rolloutMeta) subagent() bool {
	if m.ThreadSource == "subagent" {
		return true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(m.Source, &obj) == nil {
		_, ok := obj["subagent"]
		return ok
	}
	return false
}

// readRolloutMeta reads the session_meta line opening rollout name in day
// folder day of home's sessions folder, never through a link.
func readRolloutMeta(home, day, name string) (rolloutMeta, error) {
	f, err := openRollout(filepath.Join(home, rolloutsFolder, day), name)
	if err != nil {
		return rolloutMeta{}, err
	}
	defer f.Close()
	head, err := io.ReadAll(io.LimitReader(f, maxRolloutHeader+1))
	if err != nil {
		return rolloutMeta{}, fmt.Errorf("read: %w", err)
	}
	line, _, complete := bytes.Cut(head, []byte("\n"))
	switch {
	case !complete && len(head) > maxRolloutHeader:
		return rolloutMeta{}, fmt.Errorf("%w (over %d bytes)", errHeaderTooLarge, maxRolloutHeader)
	case !complete:
		return rolloutMeta{}, fmt.Errorf("%w: its session_meta isn't written yet", ErrUnknownSession)
	}
	var l struct {
		Type    string      `json:"type"`
		Payload rolloutMeta `json:"payload"`
	}
	if err := json.Unmarshal(line, &l); err != nil || l.Type != "session_meta" {
		return rolloutMeta{}, errors.New("not a Codex rollout: its first line isn't session_meta")
	}
	return l.Payload, nil
}

// openRollout opens rollout name in folder dir read-only, refusing a link
// or anything but a regular file.
func openRollout(dir, name string) (*os.File, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open the rollout's folder: %w", err)
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, name)
	if err != nil {
		return nil, fmt.Errorf("open the rollout: %w", err)
	}
	return f, nil
}
