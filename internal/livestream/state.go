package livestream

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// ErrStateLocked is Open's error when another client (another observer on
// the same checkout) holds the stream state file's lock.
var ErrStateLocked = errors.New("another live stream observer is running on this checkout (its stream state is locked); stop it first")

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

	mu      sync.Mutex
	entries map[string]stateEntry
	lock    *os.File // held for the client's lifetime; nil without a path
	lastErr string   // the last write error reported, to report each one once
}

// openState locks and loads the state file at path. An unreadable or corrupt
// file is reported through warn and treated as empty; the next write
// replaces it.
func openState(path string, warn func(format string, args ...any)) (*stateStore, error) {
	st := &stateStore{path: path, entries: map[string]stateEntry{}}
	if path == "" {
		return st, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create the stream state directory: %w", err)
	}
	lock, err := lockFile(path + ".lock")
	if err != nil {
		return nil, err
	}
	st.lock = lock
	data, err := os.ReadFile(path) //nolint:gosec // the path is the caller's state path
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		warn("live stream: cannot read the stream state %s, starting new streams: %v", path, err)
	default:
		if err := json.Unmarshal(data, &st.entries); err != nil {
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
	if st.path == "" {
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
	dir, base := filepath.Split(st.path)
	tmp, err := os.CreateTemp(dir, base+".*.tmp") // mode 0600
	if err != nil {
		return fmt.Errorf("write the stream state: %w", err)
	}
	_, werr := tmp.Write(append(data, '\n'))
	cerr := tmp.Close()
	if err := errors.Join(werr, cerr); err != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("write the stream state: %w", err)
	}
	if err := os.Rename(tmp.Name(), st.path); err != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("write the stream state: %w", err)
	}
	return nil
}

// close releases the lock.
func (st *stateStore) close() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.lock != nil {
		_ = st.lock.Close() // closing the file releases its lock
		st.lock = nil
	}
}

// validStreamID reports whether s looks like a ULID this client generates.
func validStreamID(s string) bool {
	_, ok := ulidTime(s)
	return ok
}
