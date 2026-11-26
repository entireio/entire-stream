package agentrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The live-session cache CheckEdit reads, so an edit makes no request to
// entire-api while what it knows is fresh: per file (as files.edited
// spells it), the live sessions that edited it, as a --touching query
// answered, and when. An entry younger than liveFresh is used as it is;
// one younger than liveUsable is used too, and a detached refresh
// (RefreshLive, `check-edit --refresh-live`) is started, at most one per
// checkout at a time; with no usable entry for a file the edit is asked
// about at once, as without the cache, and the answer is cached. So a
// teammate who starts editing a file is seen up to liveFresh late, and up
// to liveUsable late by the first edit after a quiet spell.

// LiveCacheDir holds the cache, in EditChecksDir: a file per Entire
// login (Options.Context) and the refresh's marker beside it.
const LiveCacheDir = EditChecksDir + "/live"

const (
	liveFresh  = 15 * time.Second
	liveUsable = time.Minute
	// liveKeep is how long an entry asked about stays in the refresh's set
	// (with the files git status lists); older entries are dropped.
	liveKeep = 10 * time.Minute
	// maxLiveFiles bounds the entries kept and the files a refresh asks
	// about (MaxTouching per request).
	maxLiveFiles      = 3 * livestream.MaxTouching
	maxLiveCacheBytes = 8 << 20
	// refreshMarkAge is when a refresh's marker is taken for one that
	// died: past it, another refresh may start.
	refreshMarkAge = 30 * time.Second
	// liveRefreshWait bounds a refresh's run.
	liveRefreshWait = 20 * time.Second
)

// liveCache is a cache file: the login's account when the entries were
// asked, and the entries by file.
type liveCache struct {
	Account string               `json:"account,omitempty"`
	Files   map[string]liveEntry `json:"files"`
	// All is the repository's live sessions, listed without a filter (the
	// shell check's count of others: liveOthers).
	All *liveEntry `json:"all,omitempty"`
}

// liveEntry is what a query said of one file: the sessions that edited
// it, when, and when an edit last needed it (Asked: in the refresh's set
// for liveKeep).
type liveEntry struct {
	At       time.Time       `json:"at"`
	Asked    time.Time       `json:"asked"`
	Sessions []cachedSession `json:"sessions,omitempty"`
}

// cachedSession is what CheckEdit needs of a live session.
type cachedSession struct {
	ID      string  `json:"id"`
	Agent   string  `json:"agent,omitempty"`
	Login   *string `json:"login,omitempty"`
	Label   string  `json:"label,omitempty"`
	Account string  `json:"account,omitempty"`
	Task    string  `json:"task,omitempty"`
}

// liveState is what the cache knows of a set of files.
type liveState int

const (
	liveMissing liveState = iota // a file without a usable entry
	liveStale                    // usable, one past liveFresh
	liveCurrent                  // all fresh
)

// liveCacheName is the cache file of login context (Options.Context).
func liveCacheName(context string) string { return editCheckName("live", context) }

// liveMarkName is the refresh marker of login context.
func liveMarkName(context string) string { return editCheckName("live-refresh", context) }

// openLiveCache opens LiveCacheDir, kept out of git, creating it.
func openLiveCache(ctx context.Context, project *Checkout) (*os.Root, error) {
	if err := project.ExcludeState(ctx); err != nil {
		return nil, err
	}
	return openStateDir(project.Repo, LiveCacheDir)
}

// readLiveFile reads cache name in dir; an absent, linked or unreadable
// one is empty.
func readLiveFile(dir *os.Root, name string) liveCache {
	c := liveCache{Files: map[string]liveEntry{}}
	info, err := dir.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return c
	}
	data, err := localfs.Read(dir, name, maxLiveCacheBytes)
	if err != nil || json.Unmarshal(data, &c) != nil || c.Files == nil {
		return liveCache{Files: map[string]liveEntry{}}
	}
	return c
}

// lookup is the sessions the entries of files say edited them, each with
// the files it edited as Touching (as a --touching query answers), and
// how current the entries are at now.
func (c *liveCache) lookup(files []string, now time.Time) ([]livestream.LiveSession, liveState) {
	state := liveCurrent
	var out []livestream.LiveSession
	for _, f := range files {
		e, ok := c.Files[f]
		age := now.Sub(e.At)
		switch {
		case !ok || age > liveUsable || age < -liveFresh:
			return nil, liveMissing
		case age > liveFresh:
			state = liveStale
		}
		for _, cs := range e.Sessions {
			i := slices.IndexFunc(out, func(s livestream.LiveSession) bool { return s.SessionID == cs.ID && accountOf(s) == cs.Account })
			if i < 0 {
				out = append(out, cs.live())
				i = len(out) - 1
			}
			out[i].Touching = append(out[i].Touching, f)
		}
	}
	return out, state
}

func (cs cachedSession) live() livestream.LiveSession {
	s := livestream.LiveSession{SessionID: cs.ID, Agent: cs.Agent, FirstPrompt: cs.Task, Owner: &livestream.LiveOwner{Login: cs.Login, Label: cs.Label}}
	s.Owner.Identity.AccountID = cs.Account
	return s
}

// cachedOf is what the cache keeps of s.
func cachedOf(s livestream.LiveSession) cachedSession {
	cs := cachedSession{ID: s.SessionID, Agent: s.Agent, Task: s.FirstPrompt}
	if s.Owner != nil {
		cs.Login, cs.Label, cs.Account = s.Owner.Login, s.Owner.Label, s.Owner.Identity.AccountID
	}
	return cs
}

func accountOf(s livestream.LiveSession) string {
	if s.Owner == nil {
		return ""
	}
	return s.Owner.Identity.AccountID
}

// record sets the entries of files from sessions, a --touching query's
// answer about them at at; asked marks them asked by an edit.
func (c *liveCache) record(files []string, sessions []livestream.LiveSession, at time.Time, asked bool) {
	for _, f := range files {
		e := liveEntry{At: at, Asked: c.Files[f].Asked}
		if asked {
			e.Asked = at
		}
		for _, s := range sessions {
			if !slices.Contains(s.Touching, f) {
				continue
			}
			e.Sessions = append(e.Sessions, cachedOf(s))
		}
		c.Files[f] = e
	}
}

// writeLiveFile merges c's entries into cache name in dir (an entry
// newer there is kept: a refresh and an edit's query may write at once),
// drops those past liveKeep and beyond maxLiveFiles (the oldest), and
// writes it atomically (0600).
func writeLiveFile(dir *os.Root, name string, c liveCache, now time.Time) error {
	merged := readLiveFile(dir, name)
	if c.Account != "" {
		merged.Account = c.Account
	}
	if c.All != nil && (merged.All == nil || !merged.All.At.After(c.All.At)) {
		merged.All = c.All
	}
	for f, e := range c.Files {
		if old, ok := merged.Files[f]; !ok || !old.At.After(e.At) {
			e.Asked = later(e.Asked, old.Asked)
			merged.Files[f] = e
		}
	}
	var names []string
	for f, e := range merged.Files {
		if now.Sub(e.At) > liveKeep && now.Sub(e.Asked) > liveKeep {
			delete(merged.Files, f)
			continue
		}
		names = append(names, f)
	}
	if len(names) > maxLiveFiles {
		slices.SortFunc(names, func(a, b string) int { return merged.Files[b].At.Compare(merged.Files[a].At) })
		for _, f := range names[maxLiveFiles:] {
			delete(merged.Files, f)
		}
	}
	data, err := json.Marshal(merged)
	if err != nil {
		return fmt.Errorf("write the live-session cache: %w", err)
	}
	return localfs.WriteAtomic(dir, name, data, 0o600) //nolint:wrapcheck // localfs names the file
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// liveSessionsFor is the live sessions that edited files (each with those
// it edited as Touching) and the login's account ("" when unknown): from
// the cache when it is usable, starting a refresh when it isn't fresh,
// else asked of entire-api at once (and cached).
func liveSessionsFor(ctx context.Context, o Options, project *Checkout, files []string) ([]livestream.LiveSession, string, error) {
	dir, err := openLiveCache(ctx, project)
	if err == nil {
		defer dir.Close()
		name := liveCacheName(o.Context)
		c := readLiveFile(dir, name)
		now := time.Now()
		if sessions, state := c.lookup(files, now); state != liveMissing {
			if state == liveStale {
				asked := liveCache{Files: map[string]liveEntry{}}
				for _, f := range files {
					e := c.Files[f]
					e.Asked = now
					asked.Files[f] = e
				}
				_ = writeLiveFile(dir, name, asked, now) //nolint:errcheck // the refresh's set: best effort
				startLiveRefresh(dir, o, project.Repo)
			}
			return sessions, c.Account, nil
		}
	}
	sessions, account, err := queryLive(ctx, o, project.Repo, files)
	if err != nil {
		return nil, "", err
	}
	if dir != nil {
		c := liveCache{Account: account, Files: map[string]liveEntry{}}
		c.record(files, sessions, time.Now(), true)
		_ = writeLiveFile(dir, liveCacheName(o.Context), c, time.Now()) //nolint:errcheck // not cached: asked again next time
	}
	return sessions, account, nil
}

// queryLive asks entire-api which live sessions edited files (in requests
// of MaxTouching; with none, the whole list), and the login's account.
func queryLive(ctx context.Context, o Options, repo string, files []string) ([]livestream.LiveSession, string, error) {
	creds := newCredentials(o, repo)
	client := livestream.NewClient(livestream.Config{Credentials: creds})
	defer client.Close()
	var sessions []livestream.LiveSession
	if len(files) == 0 { // the whole list
		got, err := client.LiveSessions(ctx, nil)
		if err != nil {
			return nil, "", fmt.Errorf("list live sessions: %s", strip(err.Error()))
		}
		sessions = got
	}
	for chunk := range slices.Chunk(files, livestream.MaxTouching) {
		got, err := client.LiveSessions(ctx, chunk)
		if err != nil {
			return nil, "", fmt.Errorf("list live sessions: %s", strip(err.Error()))
		}
		sessions = append(sessions, got...)
	}
	account := ""
	if id, ok, err := creds.AccountID(ctx); err == nil && ok {
		account = id
	}
	return sessions, account, nil
}

// LiveRefreshStart starts a refresh's process (a variable for tests: a
// test binary must never start itself).
var LiveRefreshStart = startDetachedRefresh

// RefreshLiveFlag is check-edit's flag that runs RefreshLive for the
// checkout it names.
const RefreshLiveFlag = "refresh-live"

// startLiveRefresh starts `check-edit --refresh-live` for checkout repo,
// detached, unless one is running: its marker (in dir, made with O_EXCL)
// is younger than refreshMarkAge. A marker that can't be made starts
// nothing (a folder that can't be written would start one at every edit).
func startLiveRefresh(dir *os.Root, o Options, repo string) {
	mark := liveMarkName(o.Context)
	made, err := rememberNew(dir, mark)
	if err == nil && !made {
		info, statErr := dir.Lstat(mark)
		if statErr != nil || time.Since(info.ModTime()) < refreshMarkAge || dir.Remove(mark) != nil {
			return
		}
		made, err = rememberNew(dir, mark)
	}
	if err != nil || !made {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		_ = dir.Remove(mark) //nolint:errcheck // best effort: it expires
		return
	}
	args := []string{"check-edit", "--" + RefreshLiveFlag}
	if o.Context != "" {
		args = append(args, "--context", o.Context)
	}
	args = append(args, repo)         // after the flags: flag parsing stops at it
	cmd := exec.Command(exe, args...) //nolint:gosec,noctx // this binary, fixed arguments; it outlives the hook
	cmd.Dir = repo
	if err := LiveRefreshStart(cmd); err != nil {
		_ = dir.Remove(mark) //nolint:errcheck // best effort: it expires
	}
}

// startDetachedRefresh starts cmd out of the hook's reach (its own
// session or process group: the agent ending the hook doesn't end it) and
// lets it go. A test binary isn't started.
func startDetachedRefresh(cmd *exec.Cmd) error {
	base := strings.TrimSuffix(filepath.Base(cmd.Path), ".exe")
	if strings.HasSuffix(base, ".test") {
		return errors.New("not starting a test binary")
	}
	cmd.SysProcAttr = detachedAttr()
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start the live-session refresh: %w", err)
	}
	return cmd.Process.Release() //nolint:wrapcheck // nothing to add
}

// RefreshLive asks entire-api again about the files the cache of checkout
// repo holds that an edit asked about in the last liveKeep, and those git
// status lists (at most maxLiveFiles), and writes the answers; then it
// removes its marker. A failure leaves the cache as it was.
func RefreshLive(ctx context.Context, o Options, repo string) error {
	ctx, cancel := context.WithTimeout(ctx, liveRefreshWait)
	defer cancel()
	project, err := ResolveCheckout(ctx, repo)
	if err != nil {
		return err
	}
	dir, err := openLiveCache(ctx, project)
	if err != nil {
		return err
	}
	defer dir.Close()
	defer func() { _ = dir.Remove(liveMarkName(o.Context)) }() //nolint:errcheck // best effort: it expires
	name := liveCacheName(o.Context)
	now := time.Now()
	c := readLiveFile(dir, name)
	var files []string
	for f, e := range c.Files {
		if now.Sub(e.Asked) <= liveKeep {
			files = append(files, f)
		}
	}
	slices.SortFunc(files, func(a, b string) int { return c.Files[b].Asked.Compare(c.Files[a].Asked) })
	if changed, err := changedPaths(ctx, project.Repo); err == nil {
		for _, p := range changed {
			if rel, ok := sessionsource.EditedPath(p); ok && !slices.Contains(files, rel) {
				files = append(files, rel)
			}
		}
	}
	files = files[:min(len(files), maxLiveFiles)]
	if len(files) == 0 {
		return nil
	}
	sessions, account, err := queryLive(ctx, o, project.Repo, files)
	if err != nil {
		return err
	}
	fresh := liveCache{Account: account, Files: map[string]liveEntry{}}
	fresh.record(files, sessions, time.Now(), false)
	return writeLiveFile(dir, name, fresh, time.Now())
}
