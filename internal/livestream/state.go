package livestream

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ErrSessionLocked is Claim's and Open's error when another client (another
// observer on the same checkout) holds the session's stream state lock: a
// *LockedError, which says who, matches it with errors.Is.
var ErrSessionLocked = errors.New("another observer is streaming this session (it holds the session's stream state lock)")

// LockedError is Claim's and Open's error when another client holds a
// session's stream state lock: the lock file, and who holds it as that
// client wrote it there when it took the lock (zero when nothing readable is
// there yet: the holder is between taking the lock and writing it).
type LockedError struct {
	Path   string // the lock file
	Holder Holder
}

func (e *LockedError) Error() string {
	msg := ErrSessionLocked.Error() + ": " + e.Path
	if h := e.Holder; h.PID > 0 {
		msg += fmt.Sprintf(", held by pid %d (%s) since %s", h.PID, h.Command, h.Since.Format(time.RFC3339))
	}
	return msg
}

// Is makes errors.Is(err, ErrSessionLocked) true.
func (e *LockedError) Is(target error) bool { return target == ErrSessionLocked }

// Holder is who holds a session's stream state lock, as that client wrote
// it in the lock file when it took the lock (and clears when it releases
// it).
type Holder struct {
	PID     int       `json:"pid"`
	Command string    `json:"holder,omitempty"` // its Config.Holder, e.g. "entire stream claude"
	Since   time.Time `json:"since"`
	// Run is the holder process's RunID: what it gave the agent it runs,
	// so the agent's own commands can tell its sessions. Empty in a lock
	// taken by an earlier build.
	Run string `json:"run,omitempty"`
}

// RunID is this process's run ID, random and the same for every client of
// the process: each lock this process takes names it (Holder.Run). It is
// "" when no random bytes could be read (the locks then name none).
var RunID = sync.OnceValue(func() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return ""
	}
	return hex.EncodeToString(b[:])
})

// maxHolderBytes bounds what is read of a lock file.
const maxHolderBytes = 4 << 10

// holderRecord is this process's Holder, command its Config.Holder.
func holderRecord(command string) []byte {
	b, err := json.Marshal(Holder{PID: os.Getpid(), Command: command, Since: time.Now().UTC().Truncate(time.Second), Run: RunID()})
	if err != nil {
		return nil // never: plain fields; the lock then says nothing of its holder
	}
	return append(b, '\n')
}

// writeHolder replaces f's content, a lock just taken, with holder. It is
// best effort: who holds a lock is for messages only.
func writeHolder(f *os.File, holder []byte) {
	if err := f.Truncate(0); err != nil {
		return
	}
	_, _ = f.WriteAt(holder, 0) //nolint:errcheck // best effort
}

// readHolder is what the lock file f holds; ok is false when nothing
// readable is there.
func readHolder(f *os.File) (h Holder, ok bool) {
	b := make([]byte, maxHolderBytes)
	n, _ := f.ReadAt(b, 0) //nolint:errcheck // a short read is what was written
	if json.Unmarshal(bytes.TrimSpace(b[:n]), &h) != nil || h.PID <= 0 {
		return Holder{}, false
	}
	return h, true
}

// ReadHolder is who holds session sessionID's stream state lock in the
// state directory dir, as written there; ok is false when nothing readable
// is (no lock, released, or taken by an earlier build). It reads the lock
// file without taking the lock, so it never gets in the way of a client
// claiming the session. A holder that crashed leaves its record: whether
// the holder still holds it is the caller's check (its PID still running).
func ReadHolder(dir *os.Root, sessionID string) (Holder, bool) {
	f, err := openFile(dir, stateFileName(sessionID)+".lock", os.O_RDONLY)
	if err != nil {
		return Holder{}, false
	}
	defer f.Close()
	return readHolder(f)
}

// claimWait is how long a claim waits out a lock held with no holder record:
// a HeldBy probe, or another claim before it writes its record, which hold
// it for an instant. A lock with a record is refused at once.
const claimWait = 250 * time.Millisecond

// claimLock is lockFile, retrying for up to claimWait while the lock is held
// with no holder record.
func claimLock(dir *os.Root, name string) (*os.File, error) {
	deadline := time.Now().Add(claimWait)
	for {
		f, err := lockFile(dir, name)
		var locked *LockedError
		if !errors.As(err, &locked) || locked.Holder.PID > 0 || time.Now().After(deadline) {
			return f, err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// HeldBy is who holds session sessionID's stream state lock in dir now: ok
// only while the lock is held, unlike ReadHolder, so a record a crashed
// holder left (its pid perhaps reused since) names no one. It checks by
// trying the lock without waiting; got, it lets it go at once. Where this
// package has no file lock, nothing is ever held.
func HeldBy(dir *os.Root, sessionID string) (Holder, bool) {
	name := stateFileName(sessionID) + ".lock"
	if _, err := dir.Lstat(name); err != nil {
		return Holder{}, false // no lock file: never taken, and not to be made here
	}
	f, err := lockFile(dir, name)
	var locked *LockedError
	switch {
	case errors.As(err, &locked):
		return locked.Holder, locked.Holder.PID > 0
	case err == nil:
		_ = f.Close() // free: no one holds it
	}
	return Holder{}, false
}

// lockedBy is the *LockedError for the lock file f at path, which another
// client holds, with what that client wrote in it.
func lockedBy(f *os.File, path string) *LockedError {
	h, _ := readHolder(f)
	return &LockedError{Path: path, Holder: h}
}

// ErrSourceChanged is what a Source's ResetTo or Next returns, wrapped or as
// is, when it can no longer produce the events the stream already has (its
// input was truncated or replaced). The stream then starts a new stream from
// seq 1 instead of stopping.
var ErrSourceChanged = errors.New("the source can no longer reproduce its event sequence; start a new stream")

// stateEntry is one session's saved stream, the content of its state file.
type stateEntry struct {
	// SessionID names the session: a long ID's file name is cut and hashed,
	// so readers take the ID from here, not from the name.
	SessionID string `json:"sessionId"`
	StreamID  string `json:"streamId"`
	LastSeq   int64  `json:"lastSeq"`
	LastAck   int64  `json:"lastAck"`
	Format    string `json:"format"`
	// Target is where the stream's events went: the API URL and repo ID,
	// as "<repo ID> <API URL>". A stream saved for another target is not
	// resumed (its acks are another server's). Empty in files written
	// before it existed, which resume as they did.
	Target string `json:"target,omitempty"`
	// Version is the client build that started the stream (Config.Version),
	// kept when it resumes. Empty in files written before it existed, or by
	// a client without one.
	Version string `json:"version,omitempty"`
	// Closed is set once the server has the session's session.close.
	Closed bool `json:"closed"`
	// SourcePos is how far into its input (a transcript's bytes) the
	// source had read when it produced event LastAck (Event.Pos), or, the
	// source having nothing more since, everything it had read then
	// (Positioner): what the server has covers the input up to it. 0 when
	// no acked event covers any (none acked yet) or the source doesn't
	// tell; absent in files written before it existed.
	SourcePos *int64 `json:"sourcePos,omitempty"`
}

// stateStore is a client's stream state directory: one file per session,
// each written whole after a change and guarded by its own lock, which the
// client takes when it first claims the session and holds until it closes.
// Without a directory it keeps the entries in memory only.
type stateStore struct {
	dir    *os.Root // nil without a directory, or closed
	holder []byte   // written in a lock this client takes (holderRecord)

	mu      sync.Mutex
	entries map[string]stateEntry
	locks   map[string]*os.File // the claimed sessions' locks
	lastErr string              // the last write error reported, to report each one once

	// A session's file is written at most once per saveEvery for an ack
	// (put with now unset): the first at once, the latest of those that
	// follow when the interval is over (due), and at the stream's end or the
	// client's Close (flush). It is written at once when the acked event
	// bytes not yet in it reach saveBytes.
	saveEvery time.Duration
	saveBytes int64
	saved     map[string]time.Time   // when a session's file was last written
	unsaved   map[string]int64       // event bytes acked since then
	due       map[string]*time.Timer // a session's pending write
	writes    int                    // files written, for tests
}

// saveEvery is how often, at most, a session's file is written for an ack
// alone, and saveBytes how many acked event bytes may wait for it. A file
// left behind by a crash may hold an ack up to saveEvery old and saveBytes
// behind: the next run resends the events after it, which the server drops
// as duplicates (begin) without counting them toward its session limit.
// Ending normally (Stop, Close, the stream's end) writes the last ack.
const (
	saveEvery = 15 * time.Second
	saveBytes = 16 << 20 // the most acked event bytes a kill can leave unsaved
)

// maxStateBytes bounds a session's state file: its entry is small.
const maxStateBytes = 64 << 10

// openState opens the state directory dir, creating it (0700) if missing.
// Its sessions are read as they are claimed. The directory, the files and
// their locks are never used through a symbolic link: a link planted in the
// checkout is refused, so nothing is written outside it.
func openState(dir, holder string) (*stateStore, error) {
	st := &stateStore{
		entries: map[string]stateEntry{}, locks: map[string]*os.File{}, holder: holderRecord(holder),
		saveEvery: saveEvery, saveBytes: saveBytes,
		saved: map[string]time.Time{}, unsaved: map[string]int64{}, due: map[string]*time.Timer{},
	}
	if dir == "" {
		return st, nil
	}
	root, err := openDir(dir)
	if err != nil {
		return nil, err
	}
	st.dir = root
	return st, nil
}

// claim takes session id's lock, unless this client holds it already, and
// loads its saved stream. An unreadable or corrupt file is reported through
// warn and treated as missing; the next write replaces it.
func (st *stateStore) claim(id string, warn func(format string, args ...any)) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, ok := st.locks[id]; ok {
		return nil
	}
	if st.dir == nil {
		st.locks[id] = nil // memory only, or closed: put does not write
		return nil
	}
	name := stateFileName(id)
	lock, err := claimLock(st.dir, name+".lock")
	if err != nil {
		return err
	}
	// The record first: a lock held names its holder, never the one a
	// crashed run left (HeldBy).
	writeHolder(lock, st.holder)
	path := filepath.Join(st.dir.Name(), name+".json")
	e, err := readEntry(st.dir, name+".json")
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case errors.Is(err, errNotRegular):
		_ = lock.Truncate(0) //nolint:errcheck // best effort, as on release
		_ = lock.Close()
		return fmt.Errorf("the stream state %s: %w", path, err)
	case err != nil:
		warn("live stream: cannot read the stream state %s, starting a new stream: %v", path, err)
	case e.SessionID != id || !validStreamID(e.StreamID) || e.LastAck < 0 || e.LastSeq < e.LastAck:
		warn("live stream: dropping the invalid saved stream of session %s from %s", id, path)
	default:
		st.entries[id] = e
	}
	st.locks[id] = lock
	return nil
}

// stateFileName is the name (before .json or .lock) of session id's files:
// the ID with every byte but an ASCII letter, digit, '-' or '_' written as
// %XX, so names are portable and never hidden. A name over 150 bytes is cut
// to 100 and gets '~' and a hash of the ID.
func stateFileName(id string) string {
	var b strings.Builder
	for i := range len(id) {
		c := id[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	name := b.String()
	if len(name) > 150 {
		sum := sha256.Sum256([]byte(id))
		name = name[:100] + "~" + hex.EncodeToString(sum[:16])
	}
	return name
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
	if err := checkOpened(dir, name, f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// readEntry reads and decodes the state file name in dir.
func readEntry(dir *os.Root, name string) (stateEntry, error) {
	f, err := openFile(dir, name, os.O_RDONLY)
	if err != nil {
		return stateEntry{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil {
		return stateEntry{}, err //nolint:wrapcheck // reported with the path
	}
	if len(data) > maxStateBytes {
		return stateEntry{}, fmt.Errorf("larger than %d bytes", maxStateBytes)
	}
	var e stateEntry
	if err := json.Unmarshal(data, &e); err != nil {
		return stateEntry{}, fmt.Errorf("corrupt: %w", err)
	}
	return e, nil
}

// get returns the saved stream of session id.
func (st *stateStore) get(id string) (stateEntry, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	e, ok := st.entries[id]
	return e, ok
}

// put saves the stream of session id, which the client has claimed, and
// writes its file: at once when now is set (a new stream, a lower ack, the
// session's close: anything a resume needs beyond an ack) or when the event
// bytes acked since the last write (acked, this put's included) reach
// saveBytes, else at most once per saveEvery, the latest entry when the
// interval is over (an older ack in the file only makes a resume resend
// what the server drops). A
// write error is passed to warn once (until a different one occurs); the
// entry stays in memory and a later write writes it again. Losing the file
// only means a new stream on the next run.
func (st *stateStore) put(id string, e stateEntry, now bool, acked int64, warn func(format string, args ...any)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	e.SessionID = id
	st.entries[id] = e
	if st.dir == nil || st.locks[id] == nil { // no directory, closed, or not claimed
		return
	}
	st.unsaved[id] += acked
	if !now && st.unsaved[id] < st.saveBytes {
		if wait := st.saveEvery - time.Since(st.saved[id]); wait > 0 {
			if st.due[id] == nil {
				st.due[id] = time.AfterFunc(wait, func() { st.flush(id, warn) })
			}
			return
		}
	}
	st.save(id, warn)
}

// flush writes session id's file now if a write of it is pending (put).
func (st *stateStore) flush(id string, warn func(format string, args ...any)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.due[id] != nil && st.dir != nil && st.locks[id] != nil {
		st.save(id, warn)
	}
}

// save writes session id's entry to its file, with st.mu held, and drops
// its pending write.
func (st *stateStore) save(id string, warn func(format string, args ...any)) {
	if t := st.due[id]; t != nil {
		t.Stop()
		delete(st.due, id)
	}
	st.saved[id] = time.Now()
	delete(st.unsaved, id)
	st.writes++
	if err := st.write(stateFileName(id)+".json", st.entries[id]); err != nil {
		if msg := err.Error(); msg != st.lastErr {
			st.lastErr = msg
			warn("live stream: cannot save the stream state, a restart will start new streams: %v", err)
		}
		return
	}
	st.lastErr = ""
}

// write replaces the file name with e atomically: a temporary file in the
// same directory, renamed over it. A killed process leaves either the old or
// the new file, never a partial one. The file is not synced: after a power
// loss it may read as corrupt, which only starts a new stream.
func (st *stateStore) write(name string, e stateEntry) error {
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the stream state: %w", err)
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return fmt.Errorf("write the stream state: %w", err)
	}
	tmp := name + "." + hex.EncodeToString(id[:]) + ".tmp"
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
	if err := st.rename(tmp, name); err != nil {
		_ = st.dir.Remove(tmp) //nolint:errcheck // best effort; the write failed already
		return fmt.Errorf("write the stream state: %w", err)
	}
	return nil
}

// renameWait bounds how long rename retries a rename another process's
// open file blocks (retryRename).
const renameWait = time.Second

// rename renames tmp to name in st's directory, retrying for up to
// renameWait while retryRename says another process holds name open.
func (st *stateStore) rename(tmp, name string) error {
	deadline := time.Now().Add(renameWait)
	for pause := time.Millisecond; ; pause = min(2*pause, 50*time.Millisecond) {
		err := st.dir.Rename(tmp, name)
		if err == nil || !retryRename(err) || time.Now().After(deadline) {
			return err //nolint:wrapcheck // write reports it
		}
		time.Sleep(pause)
	}
}

// close writes the pending files, then releases the locks and the
// directory. warn gets a write's error.
func (st *stateStore) close(warn func(format string, args ...any)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for id := range st.due {
		if st.dir != nil && st.locks[id] != nil {
			st.save(id, warn)
		}
	}
	clear(st.due)
	for id, lock := range st.locks {
		if lock != nil {
			// The record goes first, so a lock file names a holder only while
			// it is held (or after a crash, a process no longer running).
			_ = lock.Truncate(0) //nolint:errcheck // best effort: a record left names a process soon gone
			_ = lock.Close()     // closing the file releases its lock
		}
		delete(st.locks, id)
	}
	if st.dir != nil {
		_ = st.dir.Close()
		st.dir = nil
	}
}

// Saved is a session's saved stream, as ReadSaved returns it.
type Saved struct {
	StreamID string
	LastSeq  int64 // the last event numbered
	LastAck  int64 // the last event the server acknowledged
	Closed   bool  // the server has the session's session.close
	// SourcePos is how far into its input the acked events cover
	// (stateEntry.SourcePos): for a transcript, the bytes the server has.
	// Told only when SourcePosKnown.
	SourcePos      int64
	SourcePosKnown bool
	// Written is when the state file was last written: when the stream
	// last moved (an ack, its close) or stopped. Zero if it can't be told.
	Written time.Time
}

// maxSavedFiles bounds how many state files ReadSaved reads.
const maxSavedFiles = 10000

// ReadSaved reads the saved stream of every session in the state directory
// dir (Config.StateDir, opened by the caller without following a symbolic
// link), by session ID. It takes no lock: a file being replaced reads as its
// old or new version. Files that are not a session's state are skipped.
func ReadSaved(dir *os.Root) (map[string]Saved, error) {
	f, err := dir.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open the stream state directory: %w", err)
	}
	names, err := f.Readdirnames(maxSavedFiles)
	_ = f.Close()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("list the stream state directory: %w", err)
	}
	saved := map[string]Saved{}
	for _, name := range names {
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		e, err := readEntry(dir, name)
		if err != nil || e.SessionID == "" || stateFileName(e.SessionID)+".json" != name {
			continue
		}
		s := Saved{StreamID: e.StreamID, LastSeq: e.LastSeq, LastAck: e.LastAck, Closed: e.Closed}
		if e.SourcePos != nil {
			s.SourcePos, s.SourcePosKnown = *e.SourcePos, true
		}
		if info, err := dir.Lstat(name); err == nil {
			s.Written = info.ModTime()
		}
		saved[e.SessionID] = s
	}
	return saved, nil
}

// validStreamID reports whether s looks like a ULID this client generates.
func validStreamID(s string) bool {
	_, ok := ulidTime(s)
	return ok
}
