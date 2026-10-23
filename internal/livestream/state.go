package livestream

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// ErrStateLocked is Open's error when another client (another observer on
// the same checkout) holds the stream state file's lock.
var ErrStateLocked = errors.New("another observer is streaming this checkout (it holds the stream state lock)")

// ErrSourceChanged is what a Source's ResetTo or Next returns, wrapped or as
// is, when it can no longer produce the events the stream already has (its
// input was truncated or replaced). The stream then starts a new stream from
// seq 1 instead of stopping.
var ErrSourceChanged = errors.New("the source can no longer reproduce its event sequence; start a new stream")

// stateEntry is one session's saved stream.
type stateEntry struct {
	StreamID string `json:"streamId"`
	LastSeq  int64  `json:"lastSeq"`
	LastAck  int64  `json:"lastAck"`
	Format   string `json:"format"`
	// Closed is set once the server has the session's session.close.
	Closed bool `json:"closed"`
}

// stateStore is the stream state file of a client: every session's entry,
// kept in memory and written whole after each change. Without a path it
// keeps the entries in memory only.
type stateStore struct {
	path string
	dir  *os.Root // the state file's directory; nil without a path
	name string   // the state file's name in dir

	mu      sync.Mutex
	entries map[string]stateEntry
	lock    *os.File // held for the client's lifetime; nil without a path
	lastErr string   // the last write error reported, to report each one once
}

// maxStateBytes bounds the state file: an entry per session is small.
const maxStateBytes = 16 << 20

// openState locks and loads the state file at path. An unreadable or corrupt
// file is reported through warn and treated as empty; the next write
// replaces it. Its directory, the file and its lock are never used through a
// symbolic link: a link planted in the checkout is refused, so nothing is
// written outside it.
func openState(path string, warn func(format string, args ...any)) (*stateStore, error) {
	st := &stateStore{path: path, name: filepath.Base(path), entries: map[string]stateEntry{}}
	if path == "" {
		return st, nil
	}
	dir, err := openDir(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	lock, err := lockFile(dir, st.name+".lock")
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	st.dir, st.lock = dir, lock
	data, err := readState(dir, st.name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case errors.Is(err, errNotRegular):
		st.close()
		return nil, fmt.Errorf("the stream state %s: %w", path, err)
	case err != nil:
		warn("live stream: cannot read the stream state %s, starting new streams: %v", path, err)
	default:
		err := json.Unmarshal(data, &st.entries)
		if err == nil && st.entries == nil {
			err = errors.New("it holds null")
		}
		if err != nil {
			warn("live stream: the stream state %s is corrupt, starting new streams: %v", path, err)
			st.entries = map[string]stateEntry{}
		}
	}
	for id, e := range st.entries {
		if !validStreamID(e.StreamID) || e.LastAck < 0 || e.LastSeq < e.LastAck {
			warn("live stream: dropping the invalid saved stream of session %s from %s", id, path)
			delete(st.entries, id)
		}
	}
	return st, nil
}

// errNotRegular refuses a state file, lock or directory that is a symbolic
// link (or another non-regular file).
var errNotRegular = errors.New("not a regular file or directory (symbolic links are refused)")

// openDir creates dir (0700) if missing and opens it as a root, refusing it
// when it is a symbolic link.
func openDir(dir string) (*os.Root, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create the stream state directory: %w", err)
	}
	before, err := os.Lstat(dir)
	if err != nil {
		return nil, fmt.Errorf("inspect the stream state directory: %w", err)
	}
	if before.Mode().Type() != fs.ModeDir {
		return nil, fmt.Errorf("the stream state directory %s: %w", dir, errNotRegular)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open the stream state directory: %w", err)
	}
	if after, err := root.Stat("."); err != nil || !os.SameFile(before, after) {
		_ = root.Close()
		return nil, fmt.Errorf("the stream state directory %s changed while opening it", dir)
	}
	return root, nil
}

// openFile opens name in dir without following a symbolic link: an existing
// name must be a regular file.
func openFile(dir *os.Root, name string, flag int) (*os.File, error) {
	if info, err := dir.Lstat(name); err == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: %w", name, errNotRegular)
	}
	f, err := dir.OpenFile(name, flag|noFollow, 0o600)
	if err != nil {
		return nil, err //nolint:wrapcheck // the callers say which file; ErrNotExist must stay recognizable
	}
	return f, nil
}

// readState reads the state file name in dir.
func readState(dir *os.Root, name string) ([]byte, error) {
	f, err := openFile(dir, name, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil {
		return nil, err //nolint:wrapcheck // reported with the path
	}
	if len(data) > maxStateBytes {
		return nil, fmt.Errorf("larger than %d bytes", maxStateBytes)
	}
	return data, nil
}

// get returns the saved stream of session id.
func (st *stateStore) get(id string) (stateEntry, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	e, ok := st.entries[id]
	return e, ok
}

// put saves the stream of session id and writes the file. A write error is
// passed to warn once (until a different one occurs); the entry stays in
// memory and the next put writes it again. Losing the file only means a new
// stream on the next run.
func (st *stateStore) put(id string, e stateEntry, warn func(format string, args ...any)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.entries[id] = e
	if st.dir == nil { // no path, or closed
		return
	}
	if err := st.write(); err != nil {
		if msg := err.Error(); msg != st.lastErr {
			st.lastErr = msg
			warn("live stream: cannot save the stream state, a restart will start new streams: %v", err)
		}
		return
	}
	st.lastErr = ""
}

// write replaces the file atomically: a temporary file in the same
// directory, renamed over it. A killed process leaves either the old or the
// new file, never a partial one. The file is not synced: after a power loss
// it may read as corrupt, which only starts new streams.
func (st *stateStore) write() error {
	data, err := json.MarshalIndent(st.entries, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the stream state: %w", err)
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return fmt.Errorf("write the stream state: %w", err)
	}
	tmp := st.name + "." + hex.EncodeToString(id[:]) + ".tmp"
	f, err := openFile(st.dir, tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return fmt.Errorf("write the stream state: %w", err)
	}
	_, werr := f.Write(append(data, '\n'))
	cerr := f.Close()
	if err := errors.Join(werr, cerr); err != nil {
		_ = st.dir.Remove(tmp) //nolint:errcheck // best effort; the write failed already
		return fmt.Errorf("write the stream state: %w", err)
	}
	// Rename replaces the name itself: a link planted there is replaced, not
	// followed.
	if err := st.dir.Rename(tmp, st.name); err != nil {
		_ = st.dir.Remove(tmp) //nolint:errcheck // best effort; the write failed already
		return fmt.Errorf("write the stream state: %w", err)
	}
	return nil
}

// close releases the lock and the directory.
func (st *stateStore) close() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.lock != nil {
		_ = st.lock.Close() // closing the file releases its lock
		st.lock = nil
	}
	if st.dir != nil {
		_ = st.dir.Close()
		st.dir = nil
	}
}

// validStreamID reports whether s looks like a ULID this client generates.
func validStreamID(s string) bool {
	_, ok := ulidTime(s)
	return ok
}
