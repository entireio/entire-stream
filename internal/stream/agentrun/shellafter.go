package agentrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The check after a shell command: before it runs (ShellBefore), the
// working tree's changed files are noted when other live sessions are on
// the repository; after it (ShellAfter), the files it changed are asked
// about, and the agent is told of those another live session edited. A
// command's writes can't all be read from its text (a script, a program),
// so this is the check of what actually changed.

// shellCallsDir holds ShellBefore's notes, one per tool call, in
// EditChecksDir.
const shellCallsDir = "shell"

// liveListAge is how long the live-session cache's list of the
// repository's sessions (liveCache.All) is used, so frequent shell
// commands don't each ask the server; each caller counts those besides
// its own.
const (
	liveListAge   = 10 * time.Second
	maxNotedFiles = 2000      // a working tree's changed files ShellBefore notes
	maxNoteAge    = time.Hour // a note whose command never ended (it was refused)
	maxNotes      = 100       // notes kept (each up to maxNoteBytes)
	maxNoteBytes  = 1 << 20   // a note's size
	maxChanged    = livestream.MaxTouching
)

// ShellCall is a shell command an agent runs (or ran), as its hooks tell
// check-edit: the tool call's ID pairs the two.
type ShellCall struct {
	Agent, SessionID, Cwd, CallID string
	// Parents are the sessions of the agents that started this one: their
	// families are its own.
	Parents []string
}

// treeNote is what ShellBefore notes of the working tree: its changed
// files' states, the first maxNotedFiles in path order; Limit is the last
// path noted when there were more ("" when all were).
type treeNote struct {
	Files map[string]fileState `json:"files"`
	Limit string               `json:"limit,omitempty"`
}

// fileState is what ShellBefore notes of a changed file.
type fileState struct {
	Size  int64 `json:"s"`
	MTime int64 `json:"m"` // nanoseconds; -1 when the file is missing
}

// ShellBefore notes the working tree's changed files (git status) and
// their size and time, for ShellAfter, when other live sessions are on the
// repository; with none (as the server said in the last liveCacheAge),
// it notes nothing and costs a few stats. Failures note nothing: the
// command runs either way.
func ShellBefore(ctx context.Context, o Options, c ShellCall) error {
	root := checkoutRoot(c.Cwd)
	if root == "" || c.CallID == "" {
		return nil
	}
	others, err := liveOthers(ctx, o, c, root)
	if err != nil || others == 0 {
		return err
	}
	note, err := treeState(ctx, root)
	if err != nil {
		return err
	}
	data, err := json.Marshal(note)
	if err != nil {
		return fmt.Errorf("note the working tree: %w", err)
	}
	dir, err := openStateDir(root, EditChecksDir+"/"+shellCallsDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	pruneNotes(dir)
	return localfs.WriteAtomic(dir, callNote(c), data, 0o600) //nolint:wrapcheck // localfs names the file
}

// ShellAfter is the files the command of c changed (as against
// ShellBefore's note, which it deletes) that other live sessions edited,
// each with those sessions, when the agent session wasn't told of that
// file and those sessions yet (remembered as CheckEdit remembers). With no
// note, it costs a stat.
func ShellAfter(ctx context.Context, o Options, c ShellCall) ([]EditOverlap, error) {
	root := checkoutRoot(c.Cwd)
	if root == "" || c.CallID == "" {
		return nil, nil
	}
	dir, err := openNotes(root)
	if err != nil {
		return nil, nil
	}
	defer dir.Close()
	name := callNote(c)
	data, err := localfs.Read(dir, name, maxNoteBytes)
	if err != nil {
		return nil, nil
	}
	_ = dir.Remove(name) //nolint:errcheck // best effort: pruned later
	var before treeNote
	if err := json.Unmarshal(data, &before); err != nil || before.Files == nil {
		return nil, nil
	}
	after, err := treeState(ctx, root)
	if err != nil {
		return nil, err
	}
	changed := changedFiles(before, after)
	if len(changed) == 0 {
		return nil, nil
	}
	project, err := ResolveCheckout(ctx, c.Cwd)
	if err != nil {
		return nil, err
	}
	creds := newCredentials(o, project.Repo)
	client := livestream.NewClient(livestream.Config{Credentials: creds})
	defer client.Close()
	sessions, err := client.LiveSessions(ctx, changed)
	if err != nil {
		return nil, fmt.Errorf("list live sessions: %s", strip(err.Error()))
	}
	m := marks{self: ownSessions(ctx, project, sessions, os.Getenv(SelfEnv), o.Self), family: o.Family}
	if id, ok, err := creds.AccountID(ctx); err == nil && ok {
		m.account = id
	}
	checks, err := openEditChecks(ctx, project)
	if err != nil {
		return nil, err
	}
	defer checks.Close()
	var told []EditOverlap
	check := EditCheck{Agent: c.Agent, SessionID: c.SessionID}
	for _, f := range changed {
		ov := EditOverlap{File: f}
		var fams []string
		for _, s := range sessions {
			if m.own(s, c.SessionID, c.Parents...) || !slices.Contains(s.Touching, f) {
				continue
			}
			m.addFamily(&ov, &fams, EditSession{s, m.you(s)})
		}
		// Each family is told once, and not when the agent's edit of the
		// file already went ahead past it (a retry let through after a
		// pause, an edit that ran after the user was asked): a pause
		// refused, or a question answered No, isn't a go-ahead.
		kept := EditOverlap{File: f}
		for j, s := range ov.Sessions {
			k := editCheckKey(changedCheck, check, f, fams[j])
			if remembered(checks, k) || remembered(checks, editCheckKey(throughCheck, check, f, fams[j])) {
				continue
			}
			if err := remember(checks, k); err != nil {
				return nil, err
			}
			kept.Sessions = append(kept.Sessions, s)
		}
		if len(kept.Sessions) > 0 {
			told = append(told, kept)
		}
	}
	pruneEditChecks(checks)
	return told, nil
}

// liveOthers is how many live sessions besides the caller's are on the
// repository: from the live-session cache's list when it is younger than
// liveListAge, else from the server (then cached), the caller's own
// session left out either way. The list is shared by every agent session
// in the checkout, so it holds the sessions, not a count.
func liveOthers(ctx context.Context, o Options, c ShellCall, root string) (int, error) {
	cache, ok := readLiveList(root, o.Context)
	if !ok {
		project, err := ResolveCheckout(ctx, c.Cwd)
		if err != nil {
			return 0, err
		}
		sessions, account, err := queryLive(ctx, o, project.Repo, nil)
		if err != nil {
			return 0, err
		}
		cache = liveCache{Account: account, Files: map[string]liveEntry{}, All: &liveEntry{At: time.Now()}}
		for _, s := range sessions {
			cache.All.Sessions = append(cache.All.Sessions, cachedOf(s))
		}
		if dir, err := openLiveCache(ctx, project); err == nil {
			_ = writeLiveFile(dir, liveCacheName(o.Context), cache, time.Now()) //nolint:errcheck // not cached: asked again next time
			_ = dir.Close()
		}
	}
	sessions := make([]livestream.LiveSession, len(cache.All.Sessions))
	for i, cs := range cache.All.Sessions {
		sessions[i] = cs.live()
	}
	m := marks{self: ownSessions(ctx, &Checkout{Repo: root}, sessions, os.Getenv(SelfEnv), o.Self), account: cache.Account, family: o.Family}
	n := 0
	for _, s := range sessions {
		if !m.own(s, c.SessionID, c.Parents...) {
			n++
		}
	}
	return n, nil
}

// readLiveList reads the live-session cache of checkout root, with a list
// young enough, without creating anything.
func readLiveList(root, context string) (liveCache, bool) {
	dir, err := openExisting(root, LiveCacheDir)
	if err != nil {
		return liveCache{}, false
	}
	defer dir.Close()
	c := readLiveFile(dir, liveCacheName(context))
	if c.All == nil || time.Since(c.All.At) > liveListAge || time.Since(c.All.At) < -liveListAge {
		return liveCache{}, false
	}
	return c, true
}

// openNotes opens the shell notes' folder of checkout root, when it exists.
func openNotes(root string) (*os.Root, error) {
	return openExisting(root, EditChecksDir+"/"+shellCallsDir)
}

// openExisting opens folder rel of checkout root, one real folder at a
// time (no links), creating nothing.
func openExisting(root, rel string) (*os.Root, error) {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range strings.Split(rel, "/") {
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if err != nil {
			return nil, err //nolint:wrapcheck // localfs names the folder
		}
		dir = child
	}
	return dir, nil
}

// callNote is the note's file name for c.
func callNote(c ShellCall) string {
	return editCheckName("shell", c.Agent, c.SessionID, c.CallID)
}

// checkoutRoot is the checkout holding cwd: the nearest folder with a .git
// (a folder, or a worktree's file), found with stats only; "" when none.
func checkoutRoot(cwd string) string {
	if cwd == "" || !filepath.IsAbs(cwd) {
		return ""
	}
	for dir := filepath.Clean(cwd); ; dir = filepath.Dir(dir) {
		if _, err := os.Lstat(filepath.Join(dir, ".git")); err == nil { //nolint:gosec // the hook's working folder and its parents: a stat, nothing read
			return dir
		}
		if filepath.Dir(dir) == dir {
			return ""
		}
	}
}

// treeState notes the working tree's changed files (git status, untracked
// ones too), relative to root as files.edited spells them, with their size
// and time.
func treeState(ctx context.Context, root string) (treeNote, error) {
	paths, err := changedPaths(ctx, root)
	if err != nil {
		return treeNote{}, err
	}
	return noteFiles(paths, func(p string) (fileState, bool) {
		info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(p)))
		switch {
		case err == nil:
			return fileState{info.Size(), info.ModTime().UnixNano()}, true
		case errors.Is(err, fs.ErrNotExist):
			return fileState{MTime: -1}, true // deleted: git status lists it
		}
		return fileState{}, false
	}), nil
}

// noteFiles notes paths (as git spells them) with stat: the first
// maxNotedFiles in path order, so two notes cover the same range of paths
// whatever else changed.
func noteFiles(paths []string, stat func(string) (fileState, bool)) treeNote {
	var rels []string
	for _, p := range paths {
		if rel, ok := sessionsource.EditedPath(p); ok {
			rels = append(rels, rel)
		}
	}
	slices.Sort(rels)
	rels = slices.Compact(rels)
	note := treeNote{Files: make(map[string]fileState, min(len(rels), maxNotedFiles))}
	if len(rels) > maxNotedFiles {
		rels = rels[:maxNotedFiles]
		note.Limit = rels[len(rels)-1]
	}
	for _, rel := range rels {
		if st, ok := stat(rel); ok {
			note.Files[rel] = st
		}
	}
	return note
}

// changedFiles is the files whose state differs between the notes before
// and after (appeared, gone, or another size or time), sorted, at most
// maxChanged. When a note was cut at maxNotedFiles, only the range of
// paths both cover counts (up to the smaller limit): a file past it is
// neither gone nor new, and a change there is missed.
func changedFiles(before, after treeNote) []string {
	limit := before.Limit
	if after.Limit != "" && (limit == "" || after.Limit < limit) {
		limit = after.Limit
	}
	in := func(p string) bool { return limit == "" || p <= limit }
	var out []string
	for p, a := range after.Files {
		if b, ok := before.Files[p]; in(p) && (!ok || b != a) {
			out = append(out, p)
		}
	}
	for p := range before.Files {
		if _, ok := after.Files[p]; in(p) && !ok {
			out = append(out, p) // changed back (git checkout, git restore)
		}
	}
	slices.Sort(out)
	return out[:min(len(out), maxChanged)]
}

// pruneNotes removes the notes older than maxNoteAge (their command was
// refused, or its after hook never ran), then the oldest beyond
// maxNotes. Best effort.
func pruneNotes(dir *os.Root) {
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return
	}
	type note struct {
		name     string
		modified time.Time
	}
	var kept []note
	for _, e := range entries {
		info, err := e.Info()
		switch {
		case err != nil:
		case time.Since(info.ModTime()) > maxNoteAge:
			_ = dir.Remove(e.Name()) //nolint:errcheck // best effort
		default:
			kept = append(kept, note{e.Name(), info.ModTime()})
		}
	}
	if len(kept) <= maxNotes {
		return
	}
	slices.SortFunc(kept, func(a, b note) int { return b.modified.Compare(a.modified) })
	for _, n := range kept[maxNotes:] {
		_ = dir.Remove(n.name) //nolint:errcheck // best effort
	}
}
