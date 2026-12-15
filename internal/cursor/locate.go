package cursor

import (
	"cmp"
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

// Why Expect, Locate or Latest refused a session. Each error wraps one of
// these, with what was found.
var (
	// ErrInvalidID: not a Cursor session ID (a UUID).
	ErrInvalidID = errors.New("not a valid Cursor session ID")
	// ErrUnknownSession: no chat of Cursor's session list has the ID (or,
	// for Latest, none is in the launch folder).
	ErrUnknownSession = errors.New("no such Cursor session")
	// ErrOutsideCheckout: the session ran, or is launched, outside the
	// checkout.
	ErrOutsideCheckout = errors.New("the Cursor session is not in this checkout")
	// ErrSessionExists: the ID to launch a new session with (Expect) is
	// already a Cursor session's.
	ErrSessionExists = errors.New("already a Cursor session")
)

const (
	// maxBuckets bounds the chat folders (one per folder Cursor ran in)
	// read.
	maxBuckets = 1 << 14
	// maxChats bounds the chats read from one of them.
	maxChats = 1 << 14
	// maxListed bounds the sessions List returns, newest first.
	maxListed = 500
	// maxKnown bounds the session folders Expect remembers.
	maxKnown = 1 << 14
)

// Expect is session id about to be launched in dir (the checkout root or a
// folder inside it) with --new-session-id: its transcript will be in the
// projects folder named after dir with its links resolved, as Cursor's
// process.cwd() is. An ID in upper case is taken in lower case, as Cursor
// makes and names them; one that is already a session's (its chat in any
// folder's bucket, or its transcript in dir's projects folder) is refused
// with ErrSessionExists. It remembers the session folders already there, so
// Follow can name the others that appear (it never streams them).
func Expect(cfg Config, dir, id string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("cursor: %q is %w", id, ErrInvalidID)
	}
	id = strings.ToLower(id) // Cursor's own, which names its files
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("cursor: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	folder := folderName(physical(dir))
	names, err := transcriptsPlace(cfg, folder).dirs(maxKnown)
	if err != nil {
		return Session{}, fmt.Errorf("cursor: %w", err)
	}
	known := make(map[string]bool, len(names))
	for _, n := range names {
		known[n] = true
	}
	file := transcriptPath(cfg, folder, id)
	if known[id] {
		return Session{}, fmt.Errorf("cursor: %s is %w (%s); pass --resume %s to continue it, or no --new-session-id for a new one", id, ErrSessionExists, file, id)
	}
	_, err = eachBucket(cfg, false, func(bucket string, root *os.Root) error {
		if _, err := root.Lstat(id); err == nil {
			return fmt.Errorf("cursor: %s is %w (%s); pass --resume %s to continue it, or no --new-session-id for a new one", id, ErrSessionExists, filepath.Join(cfg.ConfigDir, chatsFolder, bucket, id), id)
		}
		return nil
	})
	if err != nil {
		return Session{}, err
	}
	return Session{ID: id, Dir: dir, File: file, folder: folder, known: known}, nil
}

// chat is a session folder of Cursor's session list.
type chat struct {
	id, bucket string
	meta       meta
	db         fs.FileInfo // its store.db; nil when missing
}

// cwd is the folder the chat ran in: its meta.json's, else, without one,
// the checkout root's when the chat is in the root's bucket.
func (c chat) cwd(repo checkout) string {
	if c.meta.CWD != "" {
		return c.meta.CWD
	}
	for _, root := range repo.roots {
		if c.bucket == bucketName(root) {
			return root
		}
	}
	return ""
}

// Locate finds CLI session id of the checkout: the chat folder of that ID in
// Cursor's session list, which says where it ran (its meta.json's cwd, or
// the checkout root for a chat without one in the root's bucket). That
// folder must be the checkout root or inside it. Subagents and Cursor IDE
// sessions (which have no chat for cursor-agent --resume) are left out;
// an ID in upper case is taken in lower case, as Cursor makes and names
// them.
// It refuses an invalid ID, an unknown session and one outside the
// checkout, each with its own error.
func Locate(cfg Config, id string) (Session, error) {
	return locate(cfg, id, false)
}

// LocateAttach finds session id of the checkout for passive attach: any CLI
// session Locate finds, or, when no chat exists for it, a Cursor IDE
// transcript directly in the checkout root's projects folder
// (projects/<folder>/agent-transcripts/<id>/<id>.jsonl). CLI subagents and
// out-of-checkout CLI sessions are still refused.
func LocateAttach(cfg Config, id string) (Session, error) {
	return locate(cfg, id, true)
}

func locate(cfg Config, id string, allowIDE bool) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !ValidID(id) {
		return Session{}, fmt.Errorf("cursor: %q is %w", id, ErrInvalidID)
	}
	id = strings.ToLower(id) // Cursor's own, which names its files
	repo := newCheckout(cfg.Repo)
	var found []chat
	outside := ""
	seenInChats := false
	_, err := eachBucket(cfg, true, func(bucket string, root *os.Root) error {
		info, err := root.Lstat(id)
		if err != nil || !info.IsDir() {
			return nil //nolint:nilerr // not in this bucket
		}
		seenInChats = true
		c := chat{id: id, bucket: bucket, meta: readMeta(root, id)}
		if c.meta.IsSubagent {
			return nil
		}
		cwd := c.cwd(repo)
		if !repo.contains(cwd) {
			outside = cmp.Or(cwd, outside, "an unknown folder")
			return nil
		}
		found = append(found, c)
		return nil
	})
	if err != nil {
		return Session{}, err
	}
	if len(found) == 0 {
		if outside != "" {
			return Session{}, fmt.Errorf("cursor: %w: session %s ran in %s, outside %q", ErrOutsideCheckout, id, outside, cfg.Repo)
		}
		if !seenInChats {
			if s, ok, err := locateIDE(cfg, repo, id, allowIDE); err != nil {
				return Session{}, err
			} else if ok {
				if allowIDE {
					return s, nil
				}
				return Session{}, fmt.Errorf("cursor: %w: %s is a Cursor IDE session (no CLI chat in %s for cursor-agent --resume); run 'entire stream attach cursor:%s' instead", ErrUnknownSession, id, filepath.Join(cfg.ConfigDir, chatsFolder), id)
			}
		}
		return Session{}, fmt.Errorf("cursor: %w %s in %s (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", ErrUnknownSession, id, filepath.Join(cfg.ConfigDir, chatsFolder))
	}
	c := slices.MaxFunc(found, func(a, b chat) int { return a.meta.Updated.Compare(b.meta.Updated) })
	dir := filepath.Clean(c.cwd(repo))
	folder := folderName(dir)
	return Session{ID: id, Dir: dir, File: transcriptPath(cfg, folder, id), folder: folder}, nil
}

// locateIDE finds a Cursor IDE session transcript directly in the checkout
// root's projects folder when no CLI chat exists in chats/.
func locateIDE(cfg Config, repo checkout, id string, report bool) (Session, bool, error) {
	for _, root := range repo.roots {
		folder := folderName(root)
		wp := readWorkspacePath(cfg, folder)
		if wp != "" && !repo.isRoot(wp) {
			continue
		}
		_, ok, err := sessionPlace(cfg, folder, id).stat(id + ".jsonl")
		if err != nil {
			return Session{}, false, err
		}
		if ok {
			if report && wp == "" && cfg.Report != nil {
				cfg.Report(fmt.Sprintf("cursor: attaching IDE session %s via projects folder %q (no workspacePath metadata to verify checkout)", id, folder))
			}
			return Session{ID: id, Dir: root, File: transcriptPath(cfg, folder, id), folder: folder}, true, nil
		}
	}
	return Session{}, false, nil
}

// Latest is the session `cursor-agent --continue` run in dir (the checkout
// root or a folder inside it) resumes, by Cursor's rule (session-scan in
// chat.ts): of the chats in dir's bucket (named after dir with its links
// resolved) that have a store.db, are not subagents and have a
// conversation, the most recently updated (its meta.json's updatedAtMs,
// else its store.db's time). A chat without a valid meta.json, which Cursor
// rebuilds from its database, counts when its transcript exists. Equal
// times go to the smaller ID. It wraps ErrUnknownSession when there is
// none, and ErrOutsideCheckout when dir is outside the checkout.
func Latest(cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !newCheckout(cfg.Repo).contains(dir) {
		return Session{}, fmt.Errorf("cursor: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	dir = filepath.Clean(dir)
	cwd := physical(dir)
	folder := folderName(cwd)
	bucket := newPlace(cfg.ConfigDir, chatsFolder, bucketName(cwd))
	root, err := bucket.open()
	if errors.Is(err, fs.ErrNotExist) {
		return Session{}, fmt.Errorf("cursor: %w launched in %s (%s does not exist)", ErrUnknownSession, dir, bucket.dir)
	}
	if err != nil {
		return Session{}, fmt.Errorf("cursor: %w", err)
	}
	defer root.Close()
	chats, _, err := chatsIn(root, bucket.dir, bucketName(cwd), nil)
	if err != nil {
		return Session{}, err
	}
	var best *chat
	var bestAt time.Time
	for i := range chats {
		c := &chats[i]
		if !c.meta.valid {
			if _, ok, err := sessionPlace(cfg, folder, c.id).stat(c.id + ".jsonl"); err != nil || !ok {
				continue
			}
		}
		at := c.meta.Updated
		if at.IsZero() {
			at = c.db.ModTime()
		}
		if best == nil || at.After(bestAt) || at.Equal(bestAt) && c.id < best.id {
			best, bestAt = c, at
		}
	}
	if best == nil {
		return Session{}, fmt.Errorf("cursor: %w launched in %s (none in %s)", ErrUnknownSession, dir, bucket.dir)
	}
	return Session{ID: best.id, Dir: dir, File: transcriptPath(cfg, folder, best.id), folder: folder}, nil
}

// chatsIn reads the chats of bucket root (path, named bucket) that Cursor
// lists: those with a store.db, not subagents, and with a conversation
// unless their meta.json is not valid (Cursor would read it from the
// database). When seen is non-nil, every valid chat ID directory in root is
// recorded in it (even those skipped) in the same pass. truncated is true
// when the bucket held more than maxChats entries.
func chatsIn(root *os.Root, path, bucket string, seen map[string]bool) ([]chat, bool, error) {
	ids, err := dirsIn(root, path, maxChats)
	if err != nil {
		return nil, false, fmt.Errorf("cursor: %w", err)
	}
	truncated := len(ids) > maxChats
	var chats []chat
	for _, id := range ids[:min(len(ids), maxChats)] {
		if !ValidID(id) {
			continue
		}
		if seen != nil {
			seen[strings.ToLower(id)] = true
		}
		db, ok := chatDB(root, id)
		if !ok {
			continue
		}
		m := readMeta(root, id)
		if m.valid && (m.IsSubagent || !m.HasConversation) {
			continue
		}
		chats = append(chats, chat{id: id, bucket: bucket, meta: m, db: db})
	}
	return chats, truncated, nil
}

// chatDB is chat id's store.db in bucket root, if it is a regular file.
func chatDB(bucket *os.Root, id string) (fs.FileInfo, bool) {
	c, err := localfs.Child(bucket, id)
	if err != nil {
		return nil, false
	}
	defer c.Close()
	info, ok, err := statIn(c, storeFile)
	return info, ok && err == nil
}

// List returns the checkout's sessions, newest first: the chats of Cursor's
// session list (as Latest reads them) that ran in the checkout root or a
// folder inside it and whose transcript exists, plus any Cursor IDE sessions
// (transcripts in the checkout root's projects folder with no chat in chats/),
// with each transcript's time and size. Subagents and chats without a
// conversation are left out; a chat without a valid meta.json counts only in
// the checkout root's bucket. It lists at most 500 sessions; symbolic links
// are skipped.
func List(cfg Config) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	repo := newCheckout(cfg.Repo)
	var listed []Listed
	// seenChat records every valid chat ID present in chats/ (including
	// subagents and empty chats) so the IDE transcript fallback never re-adds
	// a CLI session that chats/ intentionally excluded.
	seenChat := make(map[string]bool)
	chatsComplete := true
	bucketsTruncated, err := eachBucket(cfg, false, func(bucket string, root *os.Root) error {
		bucketPath := filepath.Join(cfg.ConfigDir, chatsFolder, bucket)
		chats, truncated, err := chatsIn(root, bucketPath, bucket, seenChat)
		if err != nil {
			chatsComplete = false
			return nil //nolint:nilerr // an unreadable bucket is left out
		}
		if truncated {
			chatsComplete = false
		}
		for _, c := range chats {
			cwd := c.cwd(repo)
			if !repo.contains(cwd) {
				continue
			}
			cwd = filepath.Clean(cwd)
			folder := folderName(cwd)
			info, ok, err := sessionPlace(cfg, folder, c.id).stat(c.id + ".jsonl")
			if err != nil || !ok {
				continue
			}
			listed = append(listed, Listed{ID: c.id, Dir: cwd, Modified: info.ModTime(), Size: info.Size()})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if bucketsTruncated {
		chatsComplete = false
	}
	// Only run the IDE transcript fallback when every chats/ bucket was fully
	// read; otherwise an unread CLI chat (including a subagent) could be
	// misclassified as an IDE session.
	if chatsComplete {
		seenIDE := make(map[string]bool)
		for _, root := range repo.roots {
			folder := folderName(root)
			if wp := readWorkspacePath(cfg, folder); wp != "" && !repo.isRoot(wp) {
				continue
			}
			ids, err := transcriptsPlace(cfg, folder).dirs(maxChats)
			if err != nil {
				continue
			}
			for _, id := range ids[:min(len(ids), maxChats)] {
				if !ValidID(id) {
					continue
				}
				key := strings.ToLower(id)
				if seenChat[key] || seenIDE[key] {
					continue
				}
				info, ok, err := sessionPlace(cfg, folder, id).stat(id + ".jsonl")
				if err != nil || !ok {
					continue
				}
				seenIDE[key] = true
				listed = append(listed, Listed{ID: id, Dir: root, Modified: info.ModTime(), Size: info.Size()})
			}
		}
	}
	slices.SortFunc(listed, func(a, b Listed) int {
		return cmp.Or(b.Modified.Compare(a.Modified), strings.Compare(a.ID, b.ID))
	})
	return listed[:min(len(listed), maxListed)], nil
}

// eachBucket calls fn with each chat bucket of Cursor's session list, open.
// A missing list has none. Past maxBuckets buckets it fails when strict and
// stops there otherwise (returning truncated=true).
func eachBucket(cfg Config, strict bool, fn func(bucket string, root *os.Root) error) (truncated bool, err error) {
	chats := newPlace(cfg.ConfigDir, chatsFolder)
	root, err := chats.open()
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cursor: %w", err)
	}
	defer root.Close()
	buckets, err := dirsIn(root, chats.dir, maxBuckets)
	if err != nil {
		return false, fmt.Errorf("cursor: %w", err)
	}
	if len(buckets) > maxBuckets {
		if strict {
			return false, fmt.Errorf("cursor: %s has more than %d entries; not searching them", chats.dir, maxBuckets)
		}
		truncated = true
		buckets = buckets[:maxBuckets]
	}
	for _, b := range buckets {
		bucket, err := localfs.Child(root, b)
		if err != nil {
			continue // removed, or a link, since
		}
		err = fn(b, bucket)
		_ = bucket.Close()
		if err != nil {
			return truncated, err
		}
	}
	return truncated, nil
}

// checkout is the directory tree Cursor sessions must have run in: the
// checkout root as configured and, if it differs, with links resolved.
type checkout struct{ roots []string }

func newCheckout(repo string) checkout {
	clean := filepath.Clean(repo)
	c := checkout{roots: []string{clean}}
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != clean {
		c.roots = append(c.roots, resolved)
	}
	return c
}

// isRoot reports whether dir is one of the checkout roots (exact match after
// cleaning), used to verify a projects folder's workspacePath.
func (c checkout) isRoot(dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	dir = filepath.Clean(dir)
	return slices.Contains(c.roots, dir)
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
