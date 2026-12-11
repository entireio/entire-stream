package opencode

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/localfs"
)

// LogFolder is the folder of the session logs, relative to the checkout
// root, slash-separated. Its logs are trusted as the sessions' own (a run
// that restarts streams one again from line 1), so the command refuses to
// stream when git tracks a file in it: one committed to the repository is
// not the user's session.
const LogFolder = ".entire/tmp/opencode"

// logDir is LogFolder's names.
var logDir = strings.Split(LogFolder, "/")

// logName is session id's log: the redacted snapshots of its messages, one
// per line, each written when it changed, and a drop line for each message
// the session no longer has. It only grows, so a run that restarts reads it
// again from line 1 and gets the same events.
func logName(id string) string { return id + ".redacted.jsonl" }

// failedName marks, next to session id's log, that the session's last
// export failed: the log lacks its last changes (List says so). It is
// there from the export that failed to the next that didn't, empty.
func failedName(id string) string { return id + ".export-failed" }

// logPath is session id's log, for messages.
func logPath(cfg Config, id string) string {
	return filepath.Join(append(append([]string{cfg.Repo}, logDir...), logName(id))...)
}

// place is where a session's log is: the log folder for a root session
// (root ""), or root's folder of subagent logs in it (childFolder) for a
// subagent.
type place struct {
	root string // the root session of a subagent; "" for a root session
	id   string // the session
}

// childFolder is root session root's folder of subagent logs, in the log
// folder: a folder, so List (the log folder's files) never lists a
// subagent.
func childFolder(root string) string { return root + ".subagents" }

// parentName is, next to subagent id's log, the stream ID of the session
// that launched it, written once before its log: what a later run starts
// it with (its session.open must not change).
func parentName(id string) string { return id + ".parent" }

// maxParent bounds a .parent file read back (one stream ID).
const maxParent = 1 << 10

// dropKey is the one key of a drop line, {"entireStreamDrop":"<message id>"}:
// the message left the session (a revert, a compaction). Not a message, so
// the CLI adapter would ignore it; the package's adapter turns it into Drop.
const dropKey = "entireStreamDrop"

// maxLogLine bounds a log line read back (one message's snapshot).
const maxLogLine = 256 << 20

// openLogDir opens the folder of the session logs, or (sub not "") its
// subfolder sub, creating each folder (0700) if missing and refusing any
// that is a symbolic link.
func openLogDir(repo, sub string) (*os.Root, error) {
	names := logDir
	if sub != "" {
		names = append(slices.Clone(logDir), sub)
	}
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range names {
		if err := dir.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			_ = dir.Close()
			return nil, fmt.Errorf("create %s: %w", name, err)
		}
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if err != nil {
			return nil, fmt.Errorf("the session logs' folder: %w", err)
		}
		dir = child
	}
	return dir, nil
}

// folderOf is the subfolder of p's log: its root's child folder, or none.
func (p place) folderOf() string {
	if p.root == "" {
		return ""
	}
	return childFolder(p.root)
}

// readLogDir lists the folder of the session logs (readFolder).
func readLogDir(repo string) ([]fs.DirEntry, error) { return readFolder(repo, "") }

// readFolder lists the folder of the session logs, or (sub not "") its
// subfolder sub, read only, never through a symbolic link; none when it
// (or a folder above it) is missing.
func readFolder(repo, sub string) ([]fs.DirEntry, error) {
	names := logDir
	if sub != "" {
		names = append(slices.Clone(logDir), sub)
	}
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range names {
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("the session logs' folder: %w", err)
		}
		dir = child
	}
	defer dir.Close()
	f, err := dir.Open(".")
	if err != nil {
		return nil, fmt.Errorf("the session logs' folder: %w", err)
	}
	defer f.Close()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, fmt.Errorf("the session logs' folder: %w", err)
	}
	return entries, nil
}

// sessionLog appends a session's message snapshots to its log.
type sessionLog struct {
	dir  *os.Root
	name string
	f    io.WriteCloser // appending
	// written is the digest of the last line written of each message the
	// session has; order lists each message first written, so drops are
	// written in a stable order.
	written map[string][sha256.Size]byte
	order   []string
	ordered map[string]bool // in order
	// newline: the log ends in a partial line (a write cut short), to end
	// before the next one.
	newline bool
	failed  string // failedName of the session
	marked  bool   // failed is there
}

// createLog creates p's log if it is missing (empty), so the stream can
// open it before anything is written.
func createLog(repo string, p place) error {
	dir, err := openLogDir(repo, p.folderOf())
	if err != nil {
		return err
	}
	defer dir.Close()
	f, err := localfs.OpenAppend(dir, logName(p.id))
	if err != nil {
		return fmt.Errorf("the session log: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("the session log: %w", err)
	}
	return nil
}

// openLog opens p's log for appending, reading what it holds already: the
// last snapshot of each message, so a message unchanged since is not
// written again, and which were dropped.
func openLog(repo string, p place) (*sessionLog, error) {
	dir, err := openLogDir(repo, p.folderOf())
	if err != nil {
		return nil, err
	}
	l := &sessionLog{dir: dir, name: logName(p.id), written: map[string][sha256.Size]byte{}, ordered: map[string]bool{}, failed: failedName(p.id)}
	_, err = dir.Lstat(l.failed)
	l.marked = err == nil // an earlier run's last export failed
	if err := l.load(); err != nil {
		_ = dir.Close()
		return nil, err
	}
	if l.f, err = localfs.OpenAppend(dir, l.name); err != nil {
		_ = dir.Close()
		return nil, fmt.Errorf("the session log: %w", err)
	}
	return l, nil
}

// load reads the log written so far, if any.
func (l *sessionLog) load() error {
	f, err := localfs.OpenRead(l.dir, l.name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("the session log: %w", err)
	}
	defer f.Close()
	r := bufio.NewReader(f)
	for {
		line, err := readLine(r, maxLogLine)
		if len(line) > 0 {
			l.newline = line[len(line)-1] != '\n'
			l.remember(bytes.TrimSuffix(line, []byte("\n")))
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read the session log: %w", err)
		}
	}
}

// readLine reads one line, its newline included; one longer than limit
// (maxLogLine) is read whole but returned as its last byte only, the
// newline or the last of a partial line, so the caller still knows how it
// ended (it can't be a message's snapshot this package wrote).
func readLine(r *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	dropped := false // past limit: the rest of the line is discarded too
	for {
		chunk, err := r.ReadSlice('\n')
		switch {
		case !dropped && len(line)+len(chunk) <= limit:
			line = append(line, chunk...)
		default:
			dropped = true
			if len(chunk) > 0 {
				line = append(line[:0], chunk[len(chunk)-1])
			}
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err //nolint:wrapcheck // the caller wraps it
		}
	}
}

// remember notes a line of the log: a message's snapshot, or its drop.
func (l *sessionLog) remember(line []byte) {
	if id, ok := dropped(line); ok {
		delete(l.written, id)
		return
	}
	id, ok := messageID(line)
	if !ok {
		return
	}
	l.note(id, sha256.Sum256(line))
}

// note records the last line written of message id.
func (l *sessionLog) note(id string, digest [sha256.Size]byte) {
	if !l.ordered[id] {
		l.ordered[id] = true
		l.order = append(l.order, id)
	}
	l.written[id] = digest
}

// update is updateLines of export's normalized snapshots
// (transcript.OpenCodeSnapshotLines), for the tests (the follower parses
// an export once and calls updateLines). An export it can't read changes
// nothing.
func (l *sessionLog) update(exported []byte) (changed, drops int, err error) {
	lines, err := transcript.OpenCodeSnapshotLines(exported)
	if err != nil {
		return 0, 0, fmt.Errorf("read the export: %w", err)
	}
	return l.updateLines(lines)
}

// updateLines appends the messages of lines (an export's normalized
// snapshots) that changed since they were last written (new ones in the
// export's order, which is the session's), each redacted with the CLI's
// checkpoint redaction before it is written, then a drop line for each
// message written before that lines no longer has. It writes nothing when
// nothing changed.
func (l *sessionLog) updateLines(lines [][]byte) (changed, drops int, err error) {
	var buf bytes.Buffer
	if l.newline {
		buf.WriteByte('\n')
	}
	present := make(map[string]bool, len(lines))
	type written struct {
		id     string
		digest [sha256.Size]byte
		end    int // where its line ends in buf
	}
	var news []written
	for _, line := range lines {
		r, err := redact.JSONLBytes(line)
		if err != nil {
			return 0, 0, fmt.Errorf("not written, redaction failed: %w", err)
		}
		red := r.Bytes()
		id, ok := messageID(red)
		if !ok {
			continue
		}
		present[id] = true
		digest := sha256.Sum256(red)
		if last, ok := l.written[id]; ok && last == digest {
			continue
		}
		buf.Write(red)
		buf.WriteByte('\n')
		news = append(news, written{id, digest, buf.Len()})
	}
	var gone []written // drops: no digest
	for _, id := range l.order {
		if _, ok := l.written[id]; ok && !present[id] {
			line, err := json.Marshal(map[string]string{dropKey: id})
			if err != nil {
				return 0, 0, fmt.Errorf("encode a drop: %w", err)
			}
			buf.Write(line)
			buf.WriteByte('\n')
			gone = append(gone, written{id: id, end: buf.Len()})
		}
	}
	if len(news) == 0 && len(gone) == 0 {
		return 0, 0, nil
	}
	n, err := l.f.Write(buf.Bytes())
	// The lines written whole are noted, those of a write cut short too,
	// so the next write doesn't repeat them.
	for _, w := range news {
		if w.end <= n {
			l.note(w.id, w.digest)
		}
	}
	for _, w := range gone {
		if w.end <= n {
			delete(l.written, w.id)
		}
	}
	if err != nil {
		// A write cut short may leave a partial line: the next one starts
		// on a line of its own. One that wrote nothing leaves the log as
		// it was, a partial line it ended in included.
		if n > 0 {
			l.newline = buf.Bytes()[n-1] != '\n'
		}
		return 0, 0, fmt.Errorf("write the session log: %w", err)
	}
	l.newline = false
	return len(news), len(gone), nil
}

// openLogRead opens p's log read-only, for the stream.
func openLogRead(repo string, p place) (*os.File, error) {
	dir, err := openLogDir(repo, p.folderOf())
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	f, err := localfs.OpenRead(dir, logName(p.id))
	if err != nil {
		return nil, fmt.Errorf("the session log: %w", err)
	}
	return f, nil
}

// writeParent writes, once, the stream ID of the session that launched
// subagent p (p.root set): atomically, so a later run reads all of it or
// none. One already there is left as it is.
func writeParent(repo string, p place, parent string) error {
	dir, err := openLogDir(repo, p.folderOf())
	if err != nil {
		return err
	}
	defer dir.Close()
	if _, err := dir.Lstat(parentName(p.id)); err == nil {
		return nil
	}
	if err := localfs.WriteAtomic(dir, parentName(p.id), []byte(parent), 0o600); err != nil {
		return fmt.Errorf("the subagent's parent: %w", err)
	}
	return nil
}

// readParent is the stream ID writeParent wrote for subagent p. It opens
// the folder as openLogDir does, so it creates a missing child folder
// (empty): only seed calls it, on names listChildren found there.
func readParent(repo string, p place) (string, error) {
	dir, err := openLogDir(repo, p.folderOf())
	if err != nil {
		return "", err
	}
	defer dir.Close()
	b, err := localfs.Read(dir, parentName(p.id), maxParent)
	if err != nil {
		return "", fmt.Errorf("the subagent's parent: %w", err)
	}
	return string(b), nil
}

// listChildren is the subagents of root an earlier run followed: those
// with a valid ID and a .parent in root's child folder (a log or not: a run can write it
// and stop before the log), sorted. None when the folder is missing.
func listChildren(repo, root string) ([]string, error) {
	entries, err := readFolder(repo, childFolder(root))
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, e := range entries {
		if id, ok := strings.CutSuffix(e.Name(), parentName("")); ok && ValidID(id) && e.Type().IsRegular() {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// markFailed marks, or unmarks, that the session's last export failed;
// nothing is done when it is so already.
func (l *sessionLog) markFailed(failed bool) error {
	if failed == l.marked {
		return nil
	}
	if !failed {
		if err := l.dir.Remove(l.failed); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("unmark its failed export: %w", err)
		}
		l.marked = false
		return nil
	}
	f, err := localfs.OpenAppend(l.dir, l.failed)
	if err != nil {
		return fmt.Errorf("mark its failed export: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("mark its failed export: %w", err)
	}
	l.marked = true
	return nil
}

func (l *sessionLog) close() {
	if l.f != nil {
		_ = l.f.Close()
	}
	_ = l.dir.Close()
}

// LogExport is the session a log holds, as an OpenCode 1 export: each
// message's last snapshot, in the order it was first written, without the
// messages dropped since (one written again after its drop is back, in its
// first place). transcript.Convert of it is what the log's records fold to,
// so a replay of the log can be checked against it.
func LogExport(log []byte) []byte {
	var order []string
	last := map[string][]byte{}
	gone := map[string]bool{}
	for _, line := range bytes.Split(log, []byte("\n")) {
		if id, ok := dropped(line); ok {
			gone[id] = true
			continue
		}
		id, ok := messageID(line)
		if !ok {
			continue
		}
		if _, seen := last[id]; !seen {
			order = append(order, id)
		}
		last[id], gone[id] = line, false
	}
	var b bytes.Buffer
	b.WriteString(`{"info":{},"messages":[`)
	n := 0
	for _, id := range order {
		if gone[id] {
			continue
		}
		if n > 0 {
			b.WriteByte(',')
		}
		b.Write(last[id])
		n++
	}
	b.WriteString("]}")
	return b.Bytes()
}

// messageID is the info.id of a message snapshot line.
func messageID(line []byte) (string, bool) {
	var m struct {
		Info struct {
			ID string `json:"id"`
		} `json:"info"`
	}
	if json.Unmarshal(line, &m) != nil || m.Info.ID == "" {
		return "", false
	}
	return m.Info.ID, true
}

// dropped is the message a drop line drops.
func dropped(line []byte) (string, bool) {
	if !bytes.HasPrefix(bytes.TrimSpace(line), []byte(`{"`+dropKey+`"`)) {
		return "", false
	}
	var m map[string]string
	if json.Unmarshal(line, &m) != nil || len(m) != 1 || m[dropKey] == "" {
		return "", false
	}
	return m[dropKey], true
}
