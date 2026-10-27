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
	Op         string          `json:"op"`                   // item, text, output, model, history, usage
	Method     string          `json:"method,omitempty"`     // item: item/started | item/completed
	Params     json.RawMessage `json:"params,omitempty"`     // item: the notification's params as received
	ItemID     string          `json:"itemId,omitempty"`     // text, output
	TurnID     string          `json:"turnId,omitempty"`     // history, usage
	TurnStatus string          `json:"turnStatus,omitempty"` // history
	At         string          `json:"at,omitempty"`         // RFC 3339 UTC ms: text, output, model, history, usage
	Text       string          `json:"text,omitempty"`       // text, output
	Model      string          `json:"model,omitempty"`      // model
	Item       json.RawMessage `json:"item,omitempty"`       // history: the ThreadItem
	Total      json.RawMessage `json:"total,omitempty"`      // usage: tokenUsage.total as received
	Last       json.RawMessage `json:"last,omitempty"`       // usage: tokenUsage.last as received
}

// threadLog is an open log, appended to by one Follow. Safe for concurrent
// use.
type threadLog struct {
	mu    sync.Mutex
	f     *os.File
	done  map[string]bool // IDs of items logged completed
	max   int             // the longest line appended or read back, newline excluded
	last  string          // the last model line's model, read back
	total string          // the last usage line's total, compacted
	err   error           // a failed append's error, returned by every later one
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

// maxLogLine is the longest log line read back, as sessionsource's
// maxLine (64 MiB), past which it skips a transcript line: a longer line
// would never be streamed, so it doesn't count as logged either.
const maxLogLine = 64 << 20

// openLog opens (creating) thread id's log for appending, reading back the
// items already logged completed, so a rerun doesn't log them again. A torn
// last line (a crash mid-append) is ended, so the next line stays whole.
func openLog(repo, id string) (*threadLog, error) {
	return openLogLimit(repo, id, maxLogLine)
}

// openLogLimit is openLog with lines over maxLine bytes skipped on read-back
// and refused on append.
func openLogLimit(repo, id string, maxLine int) (*threadLog, error) {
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
	l := &threadLog{f: f, done: map[string]bool{}, max: maxLine}
	torn, err := l.readBack(dir, name, maxLine)
	if err == nil && torn {
		_, err = f.Write([]byte{'\n'})
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("read back the Codex log: %w", err), f.Close())
	}
	return l, nil
}

// readBack fills done from the log's lines (the last one too when it is
// whole JSON without its newline); torn reports a last line without its
// newline. Lines over maxLine are skipped without being held.
func (l *threadLog) readBack(dir *os.Root, name string, maxLine int) (torn bool, err error) {
	r, err := localfs.OpenRead(dir, name)
	if err != nil {
		return false, fmt.Errorf("open: %w", err)
	}
	defer r.Close()
	if a, b := statOf(r), statOf(l.f); a == nil || b == nil || !os.SameFile(a, b) {
		return false, errors.New("the log changed while opening")
	}
	br := bufio.NewReaderSize(r, 64<<10)
	var line []byte
	skipping, inLine := false, false
	for {
		chunk, err := br.ReadSlice('\n')
		inLine = inLine || len(chunk) > 0
		if !skipping {
			line = append(line, chunk...)
			if len(line) > maxLine+1 { // +1: the newline
				line, skipping = line[:0], true
			}
		}
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if !skipping {
				l.note(line)
			}
			return inLine, nil
		case err != nil:
			return false, fmt.Errorf("read: %w", err)
		}
		if !skipping {
			l.note(line)
		}
		line, skipping, inLine = line[:0], false, false
	}
}

// skipOps are the ops that never complete an item, recognised by the
// prefix json.Marshal gives logEntry (op first) before any decoding.
var skipOps = [][]byte{[]byte(`{"op":"text"`), []byte(`{"op":"output"`)}

// note records the item a read-back line completes, decoding only the
// fields the completion rule needs, and the model a model line names.
func (l *threadLog) note(line []byte) {
	if m := lineModel(bytes.TrimSpace(line)); m != "" {
		l.last = m
		return
	}
	for _, p := range skipOps {
		if bytes.HasPrefix(line, p) {
			return
		}
	}
	var h struct {
		Op         string `json:"op"`
		Method     string `json:"method"`
		TurnStatus string `json:"turnStatus"`
		Params     struct {
			Item itemHead `json:"item"`
		} `json:"params"`
		Item  itemHead        `json:"item"`
		Total json.RawMessage `json:"total"`
	}
	if json.Unmarshal(line, &h) != nil {
		return
	}
	if h.Op == opUsage {
		l.total = compactJSON(h.Total)
		return
	}
	id := h.Item.ID
	if h.Op == opItem {
		id = h.Params.Item.ID
	}
	if id != "" && completedHead(h.Op, h.Method, h.TurnStatus, h.Item) {
		l.done[id] = true
	}
}

func statOf(f *os.File) os.FileInfo {
	info, err := f.Stat()
	if err != nil {
		return nil
	}
	return info
}

// errLineTooLong: an entry whose line would be over the line limit, which
// the stream would skip; it is not written.
var errLineTooLong = errors.New("the Codex log line would be over 64 MiB")

// append writes e as one line, with one write. A failed write may leave
// part of a line: the log then refuses every later append (the same error)
// until it is reopened, which ends the torn line. A line over the limit is
// refused with errLineTooLong, writing nothing.
func (l *threadLog) append(e logEntry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode a Codex log line: %w", err)
	}
	if len(b) > l.max {
		return errLineTooLong
	}
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	if _, err := l.f.Write(b); err != nil {
		l.err = fmt.Errorf("append to the Codex log: %w", err)
		return l.err
	}
	if itemCompleted(e) {
		if id := entryItemID(e); id != "" {
			l.done[id] = true
		}
	}
	if e.Op == opUsage {
		l.total = compactJSON(e.Total)
	}
	return nil
}

// lastTotal is the last usage line's total, compacted ("" for none).
func (l *threadLog) lastTotal() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total
}

// compactJSON is raw compacted ("" when it isn't JSON).
func compactJSON(raw json.RawMessage) string {
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return ""
	}
	return b.String()
}

// lastModel is the model of the last model line read back on open ("" for
// none).
func (l *threadLog) lastModel() string { return l.last }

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
