package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// Rollout is a Codex session's saved rollout file, found by LocateRollout:
// what Follow streams.
type Rollout struct {
	ID   string
	Path string // the rollout file, in a day folder of <CodexHome>/sessions
	CWD  string // session_meta's cwd
}

var (
	// ErrCompressed: Codex compressed the session's rollout (.jsonl.zst).
	ErrCompressed = errors.New("Codex compressed this inactive session; resume it in Codex to follow it") //nolint:staticcheck // Codex is a name
	// ErrArchived: Codex archived the session (its rollout moved to
	// archived_sessions).
	ErrArchived = errors.New("Codex archived this session; unarchive it (codex unarchive <id>) to follow it") //nolint:staticcheck // Codex is a name
	// ErrSubagent: the rollout is a sub-agent's, streamed with its parent.
	ErrSubagent = errors.New("the Codex session is a sub-agent's")
	// errTooManyEntries: a folder of the sessions folder has more than
	// maxRolloutEntries entries; it isn't searched.
	errTooManyEntries = fmt.Errorf("more than %d entries; not searching it", maxRolloutEntries)
	// errHeaderTooLarge: session_meta is longer than maxRolloutHeader.
	errHeaderTooLarge = errors.New("the Codex session's session_meta line is too large")
	// errNotRollout: the file's first line isn't session_meta.
	errNotRollout = errors.New("not a Codex rollout: its first line isn't session_meta")
)

const (
	// rolloutsFolder is the folder of Codex's home holding the rollouts, in
	// year/month/day folders (local time).
	rolloutsFolder = "sessions"
	// archivedFolder holds the rollouts of archived sessions.
	archivedFolder = "archived_sessions"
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
// (ErrCompressed), one Codex archived (ErrArchived), one outside the
// checkout and a sub-agent's. Links are never followed: a symbolic link is
// not a rollout, and a sessions folder that is a link is refused.
func LocateRollout(cfg Config, id string) (Rollout, error) {
	if err := checkConfig(cfg); err != nil {
		return Rollout{}, err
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
		if archived(cfg.CodexHome, id) {
			return Rollout{}, fmt.Errorf("codex: session %s: %w", id, ErrArchived)
		}
		if of := windowOf(cfg.CodexHome, id); of != "" {
			return Rollout{}, fmt.Errorf("codex: %w %s: it is a resumed part of session %s; use %s", ErrUnknownSession, id, of, of)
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

// windowOf is the session whose continuation file (rollout-<time>-<session
// id>_<id>.jsonl) has window ID id, or "".
func windowOf(home, id string) string {
	root, err := os.OpenRoot(home)
	if err != nil {
		return ""
	}
	defer root.Close()
	sessions, err := localfs.Child(root, rolloutsFolder)
	if err != nil {
		return ""
	}
	defer sessions.Close()
	of := ""
	_ = eachDayFolder(sessions, func(_ string, entries []fs.DirEntry) bool { //nolint:errcheck // "" for an unreadable folder
		for _, e := range entries {
			rest, ok := strings.CutSuffix(e.Name(), "_"+id+".jsonl")
			if ok && e.Type().IsRegular() && len(rest) >= 36 && continuation(e.Name(), rest[len(rest)-36:]) == id {
				of = rest[len(rest)-36:]
				return false
			}
		}
		return true
	})
	return of
}

// archived reports whether id's rollout (plain or compressed) is in Codex's
// archived_sessions folder, directly or in its folders down to y/m/d, never
// through a link. Unreadable folders are taken to hold none.
func archived(home, id string) bool {
	root, err := os.OpenRoot(home)
	if err != nil {
		return false
	}
	defer root.Close()
	dir, err := localfs.Child(root, archivedFolder)
	if err != nil {
		return false
	}
	defer dir.Close()
	plain := "-" + id + ".jsonl"
	var walk func(dir *os.Root, depth int) bool
	walk = func(dir *os.Root, depth int) bool {
		entries, err := readEntries(dir, archivedFolder)
		if err != nil {
			return false
		}
		for _, e := range entries {
			n := e.Name()
			if e.Type().IsRegular() && strings.HasPrefix(n, "rollout-") &&
				(strings.HasSuffix(n, plain) || strings.HasSuffix(n, plain+".zst")) {
				return true
			}
		}
		if depth == 3 {
			return false
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			child, err := localfs.Child(dir, e.Name())
			if err != nil {
				continue
			}
			found := walk(child, depth+1)
			_ = child.Close()
			if found {
				return true
			}
		}
		return false
	}
	return walk(dir, 0)
}

// eachDayFolder calls f with each y/m/d folder of sessions (real folders,
// not links) and its entries, until f returns false.
func eachDayFolder(sessions *os.Root, f func(rel string, entries []fs.DirEntry) bool) error {
	return eachDayFolderPruned(sessions, func(string, int) bool { return true }, f, nil)
}

// eachDayFolderPruned is eachDayFolder visiting only the folders keep
// accepts (rel, its depth: 1 year, 2 month, 3 day).
// With skip set, a folder of more than maxRolloutEntries entries is passed
// to it and left out instead of failing the walk.
func eachDayFolderPruned(sessions *os.Root, keep func(rel string, depth int) bool, f func(rel string, entries []fs.DirEntry) bool, skip func(rel string)) error {
	var walk func(dir *os.Root, rel string, depth int) (bool, error)
	walk = func(dir *os.Root, rel string, depth int) (bool, error) {
		entries, err := readEntries(dir, rel)
		if errors.Is(err, errTooManyEntries) && skip != nil {
			skip(rel)
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if depth == 3 {
			return f(rel, entries), nil
		}
		for _, e := range entries {
			if !e.IsDir() || !keep(path.Join(rel, e.Name()), depth+1) {
				continue
			}
			child, err := localfs.Child(dir, e.Name())
			if err != nil {
				continue // removed or replaced since listed
			}
			more, err := walk(child, path.Join(rel, e.Name()), depth+1)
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
		return nil, fmt.Errorf("codex: Codex's sessions folder %s: %w", rel, errTooManyEntries)
	}
	return entries, nil
}

// rolloutMeta is the part of a rollout's session_meta payload LocateRollout
// reads.
type rolloutMeta struct {
	ID           string          `json:"id"`
	CWD          string          `json:"cwd"`
	ThreadSource string          `json:"thread_source"`
	Originator   string          `json:"originator"`
	Source       json.RawMessage `json:"source"`
}

// subagent reports whether the rollout is a sub-agent's: its thread_source
// is "subagent", or its source is an object with a subagent key. Rollouts
// write these in lower case.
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

// parent is the thread that spawned a sub-agent's session (its source's
// subagent.thread_spawn.parent_thread_id), "" when it isn't one's or
// doesn't say.
func (m rolloutMeta) parent() string {
	var src struct {
		Subagent struct {
			ThreadSpawn struct {
				ParentThreadID string `json:"parent_thread_id"`
			} `json:"thread_spawn"`
		} `json:"subagent"`
	}
	if json.Unmarshal(m.Source, &src) != nil {
		return ""
	}
	return src.Subagent.ThreadSpawn.ParentThreadID
}

// maxSubagentDepth bounds how many sub-agent levels RootThread climbs.
const maxSubagentDepth = 8

// RootThread is the user's session a Codex session id belongs to: id, or,
// for a sub-agent's (its rollout in Codex's home says so), the thread that
// spawned it, climbed to the top. Codex runs a sub-agent's hooks and
// commands under the sub-agent's own thread ID, while only the top session
// streams. Each rollout is found newest day first (a sub-agent and its
// parent are recent), and the walk stops when ctx ends. Anything it can't
// read (no rollout, an invalid ID, ctx ended) leaves the ID it got to.
//
// rollout, when not "", is id's rollout file (a hook's transcript_path): read
// at once rather than looked for.
func RootThread(ctx context.Context, home, id, rollout string) string {
	for range maxSubagentDepth {
		if checkID(id) != nil || ctx.Err() != nil {
			return id
		}
		day, name := dayOf(home, rollout, id)
		if name == "" {
			day, name = findRolloutNewest(ctx, home, id)
		}
		rollout = ""
		if name == "" {
			return id
		}
		meta, err := readRolloutMeta(home, day, name)
		if err != nil || meta.ID != id || !meta.subagent() {
			return id
		}
		p := meta.parent()
		if p == "" || p == id {
			return id
		}
		id = p
	}
	return id
}

// dayOf is rollout's day folder (relative to home's sessions folder) and
// name when it is id's rollout in home; "" otherwise.
func dayOf(home, rollout, id string) (string, string) {
	if rollout == "" || !strings.HasSuffix(filepath.Base(rollout), "-"+id+".jsonl") {
		return "", ""
	}
	rel, err := filepath.Rel(filepath.Join(home, rolloutsFolder), filepath.Clean(rollout))
	if err != nil {
		return "", ""
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) != 4 || slices.Contains(parts, "..") {
		return "", ""
	}
	return path.Join(parts[:3]...), parts[3]
}

// HomeOfRollout is Codex's home a rollout's path is in
// (<home>/sessions/<y>/<m>/<d>/rollout-….jsonl, as a Codex hook's
// transcript_path gives it), so the home needs no variable; false for a
// path of another shape.
func HomeOfRollout(p string) (string, bool) {
	if p == "" || !filepath.IsAbs(p) || !strings.HasPrefix(filepath.Base(p), "rollout-") {
		return "", false
	}
	sessions := filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(filepath.Clean(p)))))
	if filepath.Base(sessions) != rolloutsFolder {
		return "", false
	}
	return filepath.Dir(sessions), true
}

// findRolloutNewest is id's rollout (its day folder relative to the
// sessions folder, and its name), looking in the newest year, month and
// day first; "" when none is found before ctx ends.
func findRolloutNewest(ctx context.Context, home, id string) (string, string) {
	root, err := os.OpenRoot(home)
	if err != nil {
		return "", ""
	}
	defer root.Close()
	sessions, err := localfs.Child(root, rolloutsFolder)
	if err != nil {
		return "", ""
	}
	defer sessions.Close()
	suffix := "-" + id + ".jsonl"
	var walk func(dir *os.Root, rel string, depth int) (string, string)
	walk = func(dir *os.Root, rel string, depth int) (string, string) {
		if ctx.Err() != nil {
			return "", ""
		}
		entries, err := readEntries(dir, rel)
		if err != nil {
			return "", ""
		}
		if depth == 3 {
			for _, e := range entries {
				if n := e.Name(); strings.HasPrefix(n, "rollout-") && strings.HasSuffix(n, suffix) && e.Type().IsRegular() {
					return rel, n
				}
			}
			return "", ""
		}
		slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(b.Name(), a.Name()) })
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			child, err := localfs.Child(dir, e.Name())
			if err != nil {
				continue
			}
			day, name := walk(child, path.Join(rel, e.Name()), depth+1)
			_ = child.Close()
			if name != "" || ctx.Err() != nil {
				return day, name
			}
		}
		return "", ""
	}
	return walk(sessions, "", 0)
}

// source is the session's source when it is a name ("cli", "vscode",
// "exec", "mcp", "appServer"), else "" (an object: a sub-agent's, an
// internal or a custom session).
func (m rolloutMeta) source() string {
	var s string
	if json.Unmarshal(m.Source, &s) != nil {
		return ""
	}
	return s
}

// user reports whether the session is one a user started (any named
// source), not a sub-agent's or Codex's own internal work (guardian,
// memory consolidation) or a custom source: what List shows.
func (m rolloutMeta) user() bool { return !m.subagent() && m.source() != "" }

// interactive reports whether the session is one codex resume lists by
// default: a cli or vscode session, not a sub-agent's.
func (m rolloutMeta) interactive() bool {
	return !m.subagent() && (m.source() == "cli" || m.source() == "vscode")
}

// tuiOriginators are the originators of Codex's terminal TUI: codex-tui
// (0.166: its sessions run on Codex's daemon, source "vscode"), and the
// older codex_cli_rs and codex-cli. The others its binary names
// (codex_vscode, codex_exec, codex_desktop, codex-app-server,
// codex_mcp_server, codex_sdk_ts, codex-app-server-sdk) are other clients'.
var tuiOriginators = []string{"codex-tui", "codex_cli_rs", "codex-cli"}

// terminal reports whether the session is one a terminal codex started:
// interactive, and a TUI's originator (or, with none saved, source cli).
// A new session is only ever one of these.
func (m rolloutMeta) terminal() bool {
	if !m.interactive() {
		return false
	}
	if m.Originator == "" {
		return m.source() == "cli"
	}
	return slices.Contains(tuiOriginators, m.Originator)
}

// readRolloutMeta reads the session_meta line opening rollout name in day
// folder day of home's sessions folder, never through a link.
func readRolloutMeta(home, day, name string) (rolloutMeta, error) {
	f, err := openRollout(home, day, name)
	if err != nil {
		return rolloutMeta{}, err
	}
	defer f.Close()
	return readMeta(f)
}

// readMeta reads a rollout's session_meta line from r: up to its newline,
// at most 1 MiB.
func readMeta(r io.Reader) (rolloutMeta, error) {
	br := bufio.NewReaderSize(io.LimitReader(r, maxRolloutHeader+1), 64<<10)
	var head []byte
	complete := false
	for {
		chunk, err := br.ReadSlice('\n')
		head = append(head, chunk...)
		if err == nil {
			complete = true
			break
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			if !errors.Is(err, io.EOF) {
				return rolloutMeta{}, fmt.Errorf("read: %w", err)
			}
			break
		}
	}
	line := bytes.TrimSuffix(head, []byte("\n"))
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
		return rolloutMeta{}, errNotRollout
	}
	return l.Payload, nil
}

// openRollout opens rollout name in day folder day (y/m/d) of home's
// sessions folder read-only, walking from home without following a link
// at any step, and refusing anything but a regular file.
func openRollout(home, day, name string) (*os.File, error) {
	root, err := os.OpenRoot(home)
	if err != nil {
		return nil, fmt.Errorf("open Codex's home: %w", err)
	}
	dir := root
	defer func() { _ = dir.Close() }()
	for _, part := range append([]string{rolloutsFolder}, strings.Split(filepath.ToSlash(day), "/")...) {
		child, err := localfs.Child(dir, part)
		if err != nil {
			return nil, fmt.Errorf("open the rollout's folder: %w", err)
		}
		_ = dir.Close()
		dir = child
	}
	f, err := localfs.OpenRead(dir, name)
	if err != nil {
		return nil, fmt.Errorf("open the rollout: %w", err)
	}
	return f, nil
}

// rolloutDay is the day folder (y/m/d, relative to home's sessions folder)
// of a rollout at path.
func rolloutDay(home, path string) (string, error) {
	rel, err := filepath.Rel(filepath.Join(home, rolloutsFolder), filepath.Dir(path))
	if err != nil || !filepath.IsLocal(rel) || strings.Count(filepath.ToSlash(rel), "/") != 2 {
		return "", fmt.Errorf("codex: %s is not in a day folder of Codex's sessions folder", printable(path))
	}
	return filepath.ToSlash(rel), nil
}
