package codex

// A session's rollout chain. Codex 0.156 saves a resumed session's new
// turns to a new file next to the first, rollout-<time>-<id>_<window
// id>.jsonl (its paginated history: the window's ID after the session's),
// rather than appending to rollout-<time>-<id>.jsonl (0.166 appends to the
// first file, so this is the rare case). The session's transcript is its
// files' lines in order. A session of one file is read where Codex saves
// it: nothing is copied. Only once a session has a continuation does the
// stream read a log of its files, .entire/tmp/codex/<id>.redacted.jsonl:
// each file's complete lines in order, appended as they are written, each
// line redacted as sessionsource redacts it, so the checkout never holds
// a second plaintext copy of the session.

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/cli/redact"

	"github.com/entireio/entire-stream/internal/localfs"
)

// maxLogLine is the longest line the log holds as it is, in bytes before
// its newline: sessionsource's limit, past which it streams a line as an
// empty one. The log holds such a line as an empty line, so the stream's
// events are the same from the log as from the files.
const maxLogLine = 64 << 20

// chainFile is one file of the chain and how much of it is read.
type chainFile struct {
	original  os.FileInfo // desktop file identity, retained across a move to archived_sessions
	day, name string      // day folder (y/m/d below the sessions folder) and file name
	off       int64       // bytes read (copied to the log, when there is one): always up to a newline
}

// rolloutChain is a session's files and, once it has more than one, the
// log they are copied to. Owned by one follow.
type rolloutChain struct {
	home, repo, id string
	files          []chainFile
	seen           map[string]bool // continuation names judged (taken or refused)
	unread         map[string]bool // continuations that couldn't be read for now (reported)
	waiting        string          // the day folder of the continuation the last scan waits for, or ""
	log            *os.File        // the combined log, or nil while the session is one file
	report         func(string)
	disorder       bool // an earlier file grew after a later one started (reported)
	long           bool // a line over maxLogLine was logged empty (reported)
	maxLine        int  // maxLogLine; tests lower it
	// write appends to the log (the log itself; tests inject failures).
	write io.Writer
	// err poisons the chain: a file rewritten shorter, or a failed copy
	// that couldn't be taken back (a torn or doubled range in the log),
	// so every later sync refuses until a rerun.
	err error
}

// logDir is the logs' folder, relative to the checkout: inside .entire/tmp,
// the state folder kept out of git.
var logDir = []string{".entire", "tmp", "codex"}

// openLogDir opens the logs' folder below repo without following links,
// creating it (0700) when create is set.
func openLogDir(repo string, create bool) (*os.Root, error) {
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	path := repo
	for _, name := range logDir {
		path = filepath.Join(path, name)
		if create {
			if err := dir.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
				_ = dir.Close()
				return nil, fmt.Errorf("create %s: %w", path, err)
			}
		}
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if err != nil {
			return nil, fmt.Errorf("refusing the Codex log folder %s (a symbolic link there would write outside the checkout): %w", path, err)
		}
		dir = child
	}
	return dir, nil
}

// rolloutLogName is the session's combined log name.
func rolloutLogName(id string) string { return id + ".redacted.jsonl" }

// plainLogName is the name of the unredacted copy earlier builds kept of
// every session followed; the next follow of the session removes it.
func plainLogName(id string) string { return id + ".rollout.jsonl" }

// openChain opens r's chain: the continuations there are found, an
// unredacted copy an earlier build left is removed, and a session of more
// than one file gets its log, written again from the files.
func openChain(cfg Config, r Rollout) (*rolloutChain, error) {
	rel, err := rolloutDay(cfg.CodexHome, r.Path)
	if err != nil {
		return nil, err
	}
	if err := checkID(r.ID); err != nil {
		return nil, fmt.Errorf("codex: %w", err)
	}
	c := &rolloutChain{
		home: cfg.CodexHome, repo: cfg.Repo, id: r.ID, report: cfg.report, seen: map[string]bool{}, unread: map[string]bool{},
		files: []chainFile{{day: rel, name: filepath.Base(r.Path), original: r.desktopFile}}, maxLine: maxLogLine,
	}
	if _, err := c.scan(""); err != nil {
		return nil, err
	}
	c.removeLogs()
	if len(c.files) > 1 {
		if err := c.combine(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// removeLogs removes the session's logs it no longer needs, never through
// a link: the unredacted copy of an earlier build, and, while the session
// is one file, a combined log left by an earlier run. One that can't be
// removed is reported.
func (c *rolloutChain) removeLogs() {
	dir, err := openLogDir(c.repo, false)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		c.report(fmt.Sprintf("Codex session %s: can't look for its old copy in %s: %v", c.id, printable(filepath.Join(append([]string{c.repo}, logDir...)...)), err))
		return
	}
	defer dir.Close()
	names := []string{plainLogName(c.id)}
	if c.log == nil && len(c.files) == 1 {
		names = append(names, rolloutLogName(c.id))
	}
	for _, name := range names {
		if err := dir.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			c.report(fmt.Sprintf("Codex session %s: can't remove %s: %v", c.id, printable(logPathOf(c.repo, name)), err))
		}
	}
}

// combine makes the chain read through its log, from now on: the log is
// created (0600, never through a link) or emptied, and every file is
// copied to it again from its start at the next sync.
func (c *rolloutChain) combine() error {
	dir, err := openLogDir(c.repo, true)
	if err != nil {
		return fmt.Errorf("codex: %w", err)
	}
	defer dir.Close()
	log, err := localfs.OpenAppend(dir, rolloutLogName(c.id))
	if err != nil {
		return fmt.Errorf("codex: open the session's log: %w", err)
	}
	// Not through log: on Windows an append-only handle may not truncate.
	if err := localfs.Truncate(dir, rolloutLogName(c.id), 0); err != nil {
		_ = log.Close()
		return fmt.Errorf("codex: empty the session's log: %w", err)
	}
	c.log = log
	for i := range c.files {
		c.files[i].off = 0
	}
	return nil
}

// combined reports whether the chain reads through its log.
func (c *rolloutChain) combined() bool { return c.log != nil }

func (c *rolloutChain) close() {
	if c.log != nil {
		_ = c.log.Close()
	}
}

// open opens one file of the chain, never through a link.
func (c *rolloutChain) open(cf chainFile) (*os.File, error) {
	return cf.open(c.home)
}

func (cf chainFile) open(home string) (*os.File, error) {
	f, err := openRollout(home, cf.day, cf.name)
	if cf.original == nil {
		return f, err
	}
	if errors.Is(err, fs.ErrNotExist) {
		root, e := os.OpenRoot(home)
		if e != nil {
			return nil, fmt.Errorf("open archive directory for %s: %w", cf.name, e)
		}
		defer root.Close()
		archive, e := localfs.Child(root, archivedFolder)
		if e != nil {
			return nil, fmt.Errorf("open archive directory for %s: %w", cf.name, e)
		}
		defer archive.Close()
		f, err = localfs.OpenRead(archive, cf.name)
	}
	if err != nil {
		return nil, fmt.Errorf("open desktop rollout %s: %w", cf.name, err)
	}
	info, err := f.Stat()
	if err != nil || !os.SameFile(info, cf.original) {
		_ = f.Close()
		return nil, fmt.Errorf("desktop rollout %s was replaced", cf.name)
	}
	return f, nil
}

// completeEnd is where f's last complete line ends (0 for none).
func completeEnd(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat: %w", err)
	}
	end := info.Size()
	buf := make([]byte, 64<<10)
	for end > 0 {
		n := min(int64(len(buf)), end)
		if _, err := f.ReadAt(buf[:n], end-n); err != nil && !errors.Is(err, io.EOF) {
			return 0, fmt.Errorf("read: %w", err)
		}
		if i := bytes.LastIndexByte(buf[:n], '\n'); i >= 0 {
			return end - n + int64(i) + 1, nil
		}
		end -= n
	}
	return 0, nil
}

// sync notes each file's new complete lines, in chain order, and copies
// them to the log when there is one; grew is true when there were any. An
// earlier file growing after a later one started is copied all the same,
// and reported once.
func (c *rolloutChain) sync() (grew bool, err error) {
	if c.err != nil {
		return false, c.err
	}
	for i := range c.files {
		cf := &c.files[i]
		f, err := c.open(*cf)
		if err != nil {
			if i < len(c.files)-1 && errors.Is(err, fs.ErrNotExist) {
				continue // an earlier file, copied, then compressed or archived
			}
			return grew, err
		}
		end, err := completeEnd(f)
		if err == nil && end < cf.off {
			// Codex only appends: a file shorter than what was read was
			// rewritten, and reading on would tear or double lines.
			_ = f.Close()
			c.err = fmt.Errorf("%w: %s is %d bytes, %d were streamed; rerun to stream it again", errRewritten, printable(cf.name), end, cf.off)
			return grew, c.err
		}
		if err == nil && end > cf.off {
			if i < len(c.files)-1 && c.files[i+1].off > 0 && !c.disorder {
				c.disorder = true
				c.report(fmt.Sprintf("Codex session %s: an earlier file of the session grew after a later one; its new lines are streamed after the later file's", c.id))
			}
			if c.combined() {
				err = c.copyRange(f, cf.off, end)
			}
			if err == nil {
				cf.off, grew = end, true
			}
		}
		_ = f.Close()
		if err != nil {
			return grew, fmt.Errorf("copy %s to the session's log: %w", cf.name, err)
		}
	}
	return grew, nil
}

// copyRange appends f's lines from off to end to the log, redacted, all or
// nothing: a copy that fails partway is taken back (the log truncated to
// its size before), so the next sync copies the range again from the same
// offset; one that can't be taken back poisons the log (c.err).
func (c *rolloutChain) copyRange(f *os.File, off, end int64) error {
	info, err := c.log.Stat()
	if err != nil {
		return fmt.Errorf("stat the session's log: %w", err)
	}
	w := c.write
	if w == nil {
		w = c.log
	}
	long, err := copyRedacted(w, io.NewSectionReader(f, off, end-off), c.maxLine)
	if err == nil {
		if long && !c.long {
			c.long = true
			c.report(fmt.Sprintf("Codex session %s: a line of its files is over %d MiB; not streamed (the checkpoint keeps it)", c.id, c.maxLine>>20))
		}
		return nil
	}
	if terr := c.truncateLog(info.Size()); terr != nil {
		c.err = fmt.Errorf("the session's log is torn (a copy failed: %w; taking it back failed: %w); rerun to write it again", err, terr)
		return c.err
	}
	return err
}

// copyRedacted writes r's complete lines to w, each redacted alone with the
// CLI's built-in rules (redact.JSONLBytes), as sessionsource redacts each
// line it reads: redacting a redacted line changes nothing, so the stream's
// events from the log are those from the files. A line over maxLine bytes
// is written as an empty line, as sessionsource streams it; long is true
// when there was one. A redaction error fails the copy: no line is written
// unredacted.
func copyRedacted(w io.Writer, r io.Reader, maxLine int) (long bool, err error) {
	br := bufio.NewReaderSize(r, 64<<10)
	bw := bufio.NewWriterSize(w, 64<<10)
	var line []byte
	skipping := false
	for {
		chunk, rerr := br.ReadSlice('\n')
		switch {
		case skipping:
		case len(line)+len(chunk) > maxLine+1: // over maxLine before its newline
			skipping, line = true, line[:0]
		default:
			line = append(line, chunk...)
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(rerr, io.EOF) && len(chunk) == 0 && len(line) == 0 && !skipping {
			return long, bw.Flush() //nolint:wrapcheck // sync names the file
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				rerr = io.ErrUnexpectedEOF // the range ends at a newline: the file changed
			}
			return long, fmt.Errorf("read: %w", rerr)
		}
		out := []byte("\n")
		if skipping {
			skipping, long = false, true
		} else {
			red, err := redact.JSONLBytes(line)
			if err != nil {
				return long, fmt.Errorf("redact a line: %w", err)
			}
			out = red.Bytes()
		}
		if _, err := bw.Write(out); err != nil {
			return long, err //nolint:wrapcheck // sync names the file
		}
		line = line[:0]
	}
}

// continuation is the window ID of a continuation of session id named
// name (rollout-<time>-<id>_<window>.jsonl), or "".
func continuation(name, id string) string {
	rest, ok := strings.CutSuffix(name, ".jsonl")
	if !ok || !strings.HasPrefix(name, "rollout-") {
		return ""
	}
	i := strings.LastIndex(rest, "-"+id+"_")
	if i < 0 {
		return ""
	}
	if window := rest[i+len(id)+2:]; ValidID(window) {
		return window
	}
	return ""
}

// scan adds the session's continuations not in the chain yet, from day
// folder from on ("" for all), in name order (their names start with their
// time); added is how many. A continuation whose session_meta isn't
// written yet, or that can't be read for now, is judged at a later scan
// (and the later ones with it), its folder kept in waiting; one that names another session, or
// runs outside the checkout or is a sub-agent's, is reported once and left
// out.
func (c *rolloutChain) scan(from string) (added int, err error) {
	root, err := os.OpenRoot(c.home)
	if err != nil {
		return 0, fmt.Errorf("codex: open Codex's home: %w", err)
	}
	defer root.Close()
	sessions, err := localfs.Child(root, rolloutsFolder)
	if err != nil {
		return 0, fmt.Errorf("codex: open Codex's sessions folder: %w", err)
	}
	defer sessions.Close()
	var found []chainFile
	err = eachDayFolderFrom(sessions, from, func(rel string, entries []fs.DirEntry) bool {
		for _, e := range entries {
			if e.Type().IsRegular() && continuation(e.Name(), c.id) != "" && !c.seen[e.Name()] {
				found = append(found, chainFile{day: rel, name: e.Name()})
			}
		}
		return true
	})
	if err != nil {
		return 0, err
	}
	slices.SortFunc(found, func(a, b chainFile) int { return strings.Compare(a.name, b.name) })
	c.waiting = ""
	for _, cf := range found {
		meta, err := readRolloutMeta(c.home, cf.day, cf.name)
		switch {
		case errors.Is(err, ErrUnknownSession): // session_meta not written yet
			c.waiting = cf.day
			return added, nil // later ones wait for it too: the order holds
		case errors.Is(err, errNotRollout) || errors.Is(err, errHeaderTooLarge):
			c.refuse(cf, err.Error())
			continue
		case err != nil:
			// Can't be read for now (its mode, an I/O error): read again at
			// the next look; later ones wait for it, so the order holds.
			if !c.unread[cf.name] && len(c.unread) < maxRemembered {
				c.unread[cf.name] = true
				c.report(fmt.Sprintf("Codex session %s: can't read its file %s for now (%v); reading it again shortly", c.id, printable(cf.name), err))
			}
			c.waiting = cf.day
			return added, nil
		case meta.ID != c.id && meta.ID != continuation(cf.name, c.id):
			c.refuse(cf, fmt.Sprintf("it names session %q", meta.ID))
			continue
		case meta.subagent():
			c.refuse(cf, "it is a sub-agent's")
			continue
		case !inCheckout(c.repo, meta.CWD):
			c.refuse(cf, fmt.Sprintf("it ran in %s, outside the checkout", printable(meta.CWD)))
			continue
		}
		delete(c.unread, cf.name)
		c.seen[cf.name] = true
		if c.files[0].original != nil {
			cf.original = meta.file
		}
		c.files = append(c.files, cf)
		added++
	}
	return added, nil
}

func (c *rolloutChain) refuse(cf chainFile, why string) {
	c.seen[cf.name] = true
	delete(c.unread, cf.name)
	c.report(fmt.Sprintf("%s %s: its file %s is left out: %s", NotStreaming, c.id, printable(cf.name), why))
}

// last is the chain's last file.
func (c *rolloutChain) last() chainFile { return c.files[len(c.files)-1] }

// eachDayFolderFrom is eachDayFolder for the day folders from on (y/m/d,
// compared as names: they are zero-padded), every one for "".
func eachDayFolderFrom(sessions *os.Root, from string, f func(rel string, entries []fs.DirEntry) bool) error {
	parts := strings.Split(filepath.ToSlash(from), "/")
	return eachDayFolderPruned(sessions, func(rel string, depth int) bool {
		if from == "" || len(parts) != 3 {
			return true
		}
		p := strings.Split(filepath.ToSlash(rel), "/")
		return strings.Join(p, "/") >= strings.Join(parts[:depth], "/")
	}, f, nil)
}

// logPathOf is the path of name in the checkout's Codex log folder.
func logPathOf(repo, name string) string {
	return filepath.Join(append(append([]string{repo}, logDir...), name)...)
}

// openRolloutLog opens session id's rollout log read-only
// (Transcript.Open), never through a link.
func openRolloutLog(repo, id string) (*os.File, error) {
	if err := checkID(id); err != nil {
		return nil, err
	}
	dir, err := openLogDir(repo, false)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	f, err := localfs.OpenRead(dir, rolloutLogName(id))
	if err != nil {
		return nil, fmt.Errorf("open the session's log: %w", err)
	}
	return f, nil
}

// truncateLog cuts the session's log back to size bytes, through a handle
// of its own (localfs.Truncate): c.log, append-only, can't on Windows.
func (c *rolloutChain) truncateLog(size int64) error {
	dir, err := openLogDir(c.repo, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	return localfs.Truncate(dir, rolloutLogName(c.id), size) //nolint:wrapcheck // it names the file
}
