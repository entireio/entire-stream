package codex

// The thread log: what the daemon sent for one thread, one JSON object per
// line, appended to <checkout>/.entire/tmp/codex/<thread>.jsonl. It is the
// stream's transcript (sessionsource reads it with the adapter), so the
// stream's records are exactly the mapping of what the daemon sent.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/entireio/entire-stream/internal/localfs"
)

// logDir is the logs' folder, relative to the checkout: inside .entire/tmp,
// the state folder kept out of git.
var logDir = []string{".entire", "tmp", "codex"}

// logEntry is one line of the log.
type logEntry struct {
	Op         string          `json:"op"`                   // item, text, output, model, history
	Method     string          `json:"method,omitempty"`     // item: item/started | item/completed
	Params     json.RawMessage `json:"params,omitempty"`     // item: the notification's params as received
	ItemID     string          `json:"itemId,omitempty"`     // text, output
	TurnID     string          `json:"turnId,omitempty"`     // history
	TurnStatus string          `json:"turnStatus,omitempty"` // history
	At         string          `json:"at,omitempty"`         // RFC 3339 UTC ms: text, output, model, history
	Text       string          `json:"text,omitempty"`       // text, output
	Model      string          `json:"model,omitempty"`      // model
	Item       json.RawMessage `json:"item,omitempty"`       // history: the ThreadItem
}

// threadLog is an open log, appended to by one Follow. Safe for concurrent
// use.
type threadLog struct {
	mu   sync.Mutex
	f    *os.File
	done map[string]bool // IDs of items logged completed
}

// logPath is the log of thread id in checkout repo.
func logPath(repo, id string) string {
	return filepath.Join(append(append([]string{repo}, logDir...), id+".jsonl")...)
}

// logName is the log's file name, after checking the ID.
func logName(id string) (string, error) {
	if err := checkID(id); err != nil {
		return "", err
	}
	return id + ".jsonl", nil
}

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

// openLog opens (creating) thread id's log for appending, reading back the
// items already logged completed, so a rerun doesn't log them again. A torn
// last line (a crash mid-append) is ended, so the next line stays whole.
func openLog(repo, id string) (*threadLog, error) {
	name, err := logName(id)
	if err != nil {
		return nil, err
	}
	dir, err := openLogDir(repo, true)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	f, err := localfs.OpenAppend(dir, name)
	if err != nil {
		return nil, fmt.Errorf("open the Codex log: %w", err)
	}
	l := &threadLog{f: f, done: map[string]bool{}}
	torn, err := l.readBack(dir, name)
	if err == nil && torn {
		_, err = f.Write([]byte{'\n'})
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("read back the Codex log: %w", err), f.Close())
	}
	return l, nil
}

// readBack fills done from the log's complete lines; torn reports a last
// line without its newline.
func (l *threadLog) readBack(dir *os.Root, name string) (torn bool, err error) {
	r, err := localfs.OpenRead(dir, name)
	if err != nil {
		return false, fmt.Errorf("open: %w", err)
	}
	defer r.Close()
	if a, b := statOf(r), statOf(l.f); a == nil || b == nil || !os.SameFile(a, b) {
		return false, errors.New("the log changed while opening")
	}
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return len(line) > 0, nil
		}
		if err != nil {
			return false, fmt.Errorf("read: %w", err)
		}
		var e logEntry
		if json.Unmarshal(bytes.TrimSpace(line), &e) == nil && itemCompleted(e) {
			if id := entryItemID(e); id != "" {
				l.done[id] = true
			}
		}
	}
}

func statOf(f *os.File) os.FileInfo {
	info, err := f.Stat()
	if err != nil {
		return nil
	}
	return info
}

// append writes e as one line, with one write.
func (l *threadLog) append(e logEntry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode a Codex log line: %w", err)
	}
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.f.Write(b); err != nil {
		return fmt.Errorf("append to the Codex log: %w", err)
	}
	if itemCompleted(e) {
		if id := entryItemID(e); id != "" {
			l.done[id] = true
		}
	}
	return nil
}

// completed reports whether item itemID is logged completed.
func (l *threadLog) completed(itemID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done[itemID]
}

// close closes the log.
func (l *threadLog) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.f.Close(); err != nil {
		return fmt.Errorf("close the Codex log: %w", err)
	}
	return nil
}

// openRead opens thread id's log read-only at its start (Transcript.Open),
// never through a link.
func openRead(repo, id string) (*os.File, error) {
	name, err := logName(id)
	if err != nil {
		return nil, err
	}
	dir, err := openLogDir(repo, false)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	f, err := localfs.OpenRead(dir, name)
	if err != nil {
		return nil, fmt.Errorf("open the Codex log: %w", err)
	}
	return f, nil
}
