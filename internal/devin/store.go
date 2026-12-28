package devin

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
	"strings"

	"github.com/entireio/cli/redact"

	"github.com/entireio/entire-stream/internal/localfs"
)

// LogFolder is the folder of the session logs, relative to the checkout
// root, slash-separated. Its logs are trusted as the sessions' own (a run
// that restarts streams one again from line 1), so the command refuses to
// stream when git tracks a file in it: one committed to the repository is
// not the user's session.
const LogFolder = ".entire/tmp/devin"

// maxLogLine bounds a log line read back (one message's snapshot).
const maxLogLine = 256 << 20

// logName is session id's log: the redacted snapshots of its messages, one
// per line, each written when it changed, and a drop line (dropKey) for each
// message that left the conversation. It only grows, so a run that restarts
// reads it again from line 1 and gets the same events.
func logName(id string) string { return id + ".redacted.jsonl" }

// logPath is session id's log, for messages.
func logPath(repo, id string) string {
	return filepath.Join(repo, filepath.FromSlash(LogFolder), logName(id))
}

// openLogDir opens the folder of the session logs, creating each folder of it
// (0700) if missing and refusing any that is a symbolic link.
func openLogDir(repo string) (*os.Root, error) {
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for name := range strings.SplitSeq(LogFolder, "/") {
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

// readLogDir lists the folder of the session logs, creating nothing: a
// missing folder is an empty one, and one behind a symbolic link is refused.
func readLogDir(repo string) ([]fs.DirEntry, error) {
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for name := range strings.SplitSeq(LogFolder, "/") {
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err == nil {
			if _, gitErr := child.Lstat(gitEntry); gitErr == nil {
				_ = child.Close()
				return nil, fmt.Errorf("%s is a git repository of its own, so its logs aren't this user's", name)
			}
		}
		if err != nil {
			return nil, err //nolint:wrapcheck // the caller wraps it
		}
		dir = child
	}
	defer dir.Close()
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return nil, fmt.Errorf("list them: %w", err)
	}
	return entries, nil
}

// openLogRead opens session id's log read-only, for the stream.
func openLogRead(repo, id string) (*os.File, error) {
	dir, err := openLogDir(repo)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	f, err := localfs.OpenRead(dir, logName(id))
	if err != nil {
		return nil, fmt.Errorf("the session log: %w", err)
	}
	return f, nil
}

// createLog creates session id's log if it is missing (empty), so the stream
// can open it before anything is written.
func createLog(repo, id string) error {
	dir, err := openLogDir(repo)
	if err != nil {
		return err
	}
	defer dir.Close()
	f, err := localfs.OpenAppend(dir, logName(id))
	if err == nil {
		err = f.Close()
	}
	if err != nil {
		return fmt.Errorf("the session log: %w", err)
	}
	return nil
}

// sessionLog appends a session's message snapshots to its log.
type sessionLog struct {
	f io.WriteCloser // appending
	// written is the digest of the last line written of each message shown;
	// order lists each message first written, so drops are written in a
	// stable order.
	written map[string][sha256.Size]byte
	order   []string
	ordered map[string]bool // in order
	// ours are the messages that this run showed to belong here. Only they are
	// written again or dropped.
	ours map[string]bool
	// checked is the digest, before redaction, of each message whose last
	// written line is still what it gives: redacting is what a look costs
	// most. It is this process's only, as are the redaction rules.
	checked map[string][sha256.Size]byte
	// partial: the log ends in part of a line (a write cut short), to end
	// before the next one.
	partial bool
}

// openLog opens session id's log for appending, reading what it holds
// already, so that a message unchanged since is not written again.
func openLog(repo, id string) (*sessionLog, error) {
	dir, err := openLogDir(repo)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	l := &sessionLog{written: map[string][sha256.Size]byte{}, checked: map[string][sha256.Size]byte{}, ordered: map[string]bool{}, ours: map[string]bool{}}
	if err := l.load(dir, logName(id)); err != nil {
		return nil, fmt.Errorf("read the session log: %w", err)
	}
	if l.f, err = localfs.OpenAppend(dir, logName(id)); err != nil {
		return nil, fmt.Errorf("the session log: %w", err)
	}
	return l, nil
}

// has reports whether message id was ever written to the log.
func (l *sessionLog) has(id string) bool { return l.ordered[id] }

func (l *sessionLog) close() { _ = l.f.Close() }

// load reads the log written so far, if any.
func (l *sessionLog) load(dir *os.Root, name string) error {
	f, err := localfs.OpenRead(dir, name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err //nolint:wrapcheck // the caller wraps it
	}
	defer f.Close()
	lines := bufio.NewReader(f)
	for {
		line, err := lines.ReadBytes('\n')
		if len(line) > maxLogLine {
			return fmt.Errorf("a line is longer than %d bytes", maxLogLine)
		}
		if len(line) > 0 {
			whole := line[len(line)-1] == '\n'
			l.partial = !whole
			if whole {
				l.remember(line[:len(line)-1])
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err //nolint:wrapcheck // the caller wraps it
		}
	}
}

// remember notes a line of the log: a message's snapshot, or its drop.
func (l *sessionLog) remember(line []byte) {
	if id, ok := dropped(line); ok {
		delete(l.written, id)
		return
	}
	if id := snapshotID(line); id != "" {
		l.note(id, sha256.Sum256(line))
	}
}

// note records the last line written of message id.
func (l *sessionLog) note(id string, digest [sha256.Size]byte) {
	if !l.ordered[id] {
		l.ordered[id] = true
		l.order = append(l.order, id)
	}
	l.written[id] = digest
}

// snapshotID is the message ID of a snapshot line, "" for any other line.
func snapshotID(line []byte) string {
	var s struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(line, &s) != nil {
		return ""
	}
	return s.ID
}

// update appends the messages of shown that changed since they were last
// written, each redacted with the CLI's checkpoint redaction before it is
// written, then, unless keep, a drop line for each message written before
// that shown no longer has. An earlier run's message (snapshot.earlier) stays
// as it was written. It returns whether it wrote anything.
func (l *sessionLog) update(shown []snapshot, keep bool) (bool, error) {
	var buf bytes.Buffer
	if l.partial {
		buf.WriteByte('\n')
	}
	type change struct {
		id     string
		digest *[sha256.Size]byte // nil for a drop
		end    int                // where its line ends in buf
	}
	var changes []change
	add := func(id string, digest *[sha256.Size]byte, line []byte) {
		buf.Write(line)
		buf.WriteByte('\n')
		changes = append(changes, change{id, digest, buf.Len()})
	}
	present := make(map[string]bool, len(shown))
	for _, s := range shown {
		present[s.ID] = true
		if s.earlier {
			continue
		}
		l.ours[s.ID] = true
		line, err := json.Marshal(s)
		if err != nil {
			return false, fmt.Errorf("encode a message: %w", err)
		}
		raw := sha256.Sum256(line)
		if _, ok := l.written[s.ID]; ok && l.checked[s.ID] == raw {
			continue
		}
		r, err := redact.JSONLBytes(line)
		if err != nil {
			return false, fmt.Errorf("not written, redaction failed: %w", err)
		}
		line = bytes.TrimSpace(r.Bytes())
		// The ID is what tells messages apart: one redaction changed would
		// put two messages in one place.
		if snapshotID(line) != s.ID || bytes.IndexByte(line, '\n') >= 0 {
			return false, errors.New("not written: redaction changed a message's ID")
		}
		digest := sha256.Sum256(line)
		if last, ok := l.written[s.ID]; !ok || last != digest {
			add(s.ID, &digest, line)
			delete(l.checked, s.ID) // until a look finds it written
		} else {
			l.checked[s.ID] = raw
		}
	}
	for _, id := range l.order {
		if _, ok := l.written[id]; ok && !present[id] && l.ours[id] && !keep {
			line, err := json.Marshal(map[string]string{dropKey: id})
			if err != nil {
				return false, fmt.Errorf("encode a drop: %w", err)
			}
			add(id, nil, line)
		}
	}
	if len(changes) == 0 {
		return false, nil
	}
	n, err := l.f.Write(buf.Bytes())
	// The lines written whole are noted, those of a write cut short too, so
	// that the next write doesn't repeat them.
	for _, c := range changes {
		switch {
		case c.end > n:
		case c.digest == nil:
			delete(l.written, c.id)
		default:
			l.note(c.id, *c.digest)
		}
	}
	if n > 0 {
		l.partial = buf.Bytes()[n-1] != '\n'
	}
	if err != nil {
		return n > 0, fmt.Errorf("write the session log: %w", err)
	}
	return true, nil
}
