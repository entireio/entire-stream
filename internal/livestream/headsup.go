package livestream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
)

// headsUpSuffix ends a session's heads-up file, beside its state file:
// <stateFileName(id)>.heads-up.json.
const headsUpSuffix = ".heads-up.json"

const (
	// maxHeadsUpKeys caps each list of a HeadsUp; the oldest go first.
	maxHeadsUpKeys = 1024
	// maxHeadsUpBytes bounds what is read of a heads-up file.
	maxHeadsUpBytes = 4 << 20
)

// ErrHeadsUpUnreadable is a heads-up file whose content is not this
// session's heads-up (corrupt, another session's, over the bound, or not a
// regular file): the next save replaces it. Any other LoadHeadsUp error
// (I/O, a session not claimed) says nothing of the file's content.
var ErrHeadsUpUnreadable = errors.New("the heads-up file is unreadable")

// errNotClaimed refuses a heads-up read or write for a session this client
// doesn't hold the lock of.
var errNotClaimed = errors.New("the session is not claimed by this client")

// OverlapKey names one overlap for the heads-up: the other session (its
// family's root) and the path.
type OverlapKey struct {
	Session string `json:"session"`
	Path    string `json:"path"`
}

// HeadsUp is what `entire stream` has told about a session's overlaps, kept
// beside its stream state so a restart or resume doesn't tell it again.
type HeadsUp struct {
	// Seen are the overlaps reported (status log, desktop), oldest first.
	Seen []OverlapKey `json:"seen"`
	// Given are the overlaps given to the agent, oldest first. This build
	// gives the agent nothing: it keeps them as loaded, so a build that does
	// doesn't give them again after this one ran.
	Given []OverlapKey `json:"given,omitempty"`
}

// headsUpFile is a heads-up file's content.
type headsUpFile struct {
	HeadsUp

	SessionID string `json:"sessionId"`
}

// LoadHeadsUp reads session sessionID's heads-up, which this client must
// have claimed (Claim or Open). A missing file is an empty HeadsUp, and so
// is one without a state directory. The file is never read through a
// symbolic link.
func (c *Client) LoadHeadsUp(sessionID string) (HeadsUp, error) {
	if c.stateErr != nil {
		return HeadsUp{}, c.stateErr
	}
	return c.state.loadHeadsUp(sessionID)
}

// SaveHeadsUp replaces session sessionID's heads-up, which this client must
// have claimed; each list keeps its newest maxHeadsUpKeys, and the oldest
// keys of the longer list go while the file would be over maxHeadsUpBytes.
// Without a state directory it does nothing.
func (c *Client) SaveHeadsUp(sessionID string, h HeadsUp) error {
	if c.stateErr != nil {
		return c.stateErr
	}
	return c.state.saveHeadsUp(sessionID, h)
}

func (st *stateStore) loadHeadsUp(id string) (HeadsUp, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	lock, ok := st.locks[id]
	if !ok {
		return HeadsUp{}, fmt.Errorf("heads-up of session %s: %w", id, errNotClaimed)
	}
	if st.dir == nil || lock == nil {
		return HeadsUp{}, nil
	}
	name := stateFileName(id) + headsUpSuffix
	f, err := openFile(st.dir, name, os.O_RDONLY)
	if errors.Is(err, fs.ErrNotExist) {
		return HeadsUp{}, nil
	}
	if errors.Is(err, errNotRegular) {
		return HeadsUp{}, fmt.Errorf("heads-up of session %s: %s: %w", id, name, ErrHeadsUpUnreadable)
	}
	if err != nil {
		return HeadsUp{}, fmt.Errorf("heads-up of session %s: %w", id, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxHeadsUpBytes+1))
	if err != nil {
		return HeadsUp{}, fmt.Errorf("heads-up of session %s: %w", id, err)
	}
	var h headsUpFile
	if len(data) > maxHeadsUpBytes || json.Unmarshal(data, &h) != nil || h.SessionID != id {
		return HeadsUp{}, fmt.Errorf("heads-up of session %s: %s: %w", id, name, ErrHeadsUpUnreadable)
	}
	return h.HeadsUp, nil
}

func (st *stateStore) saveHeadsUp(id string, h HeadsUp) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	lock, ok := st.locks[id]
	if !ok {
		return fmt.Errorf("heads-up of session %s: %w", id, errNotClaimed)
	}
	if st.dir == nil || lock == nil {
		return nil
	}
	data, err := encodeHeadsUp(id, h)
	if err != nil {
		return fmt.Errorf("heads-up of session %s: %w", id, err)
	}
	if err := st.writeFile(stateFileName(id)+headsUpSuffix, data); err != nil {
		return fmt.Errorf("heads-up of session %s: %w", id, err)
	}
	return nil
}

// encodeHeadsUp is session id's heads-up file content, without the newline
// writeFile adds: each list's newest maxHeadsUpKeys, then the oldest keys of
// the longer list dropped until the file fits in maxHeadsUpBytes, so the
// next load never refuses what a save wrote.
func encodeHeadsUp(id string, h HeadsUp) ([]byte, error) {
	h.Seen, h.Given = newest(h.Seen), newest(h.Given)
	for {
		data, err := encodeJSON(headsUpFile{SessionID: id, HeadsUp: h})
		if err != nil {
			return nil, err
		}
		over := len(data) + 1 - maxHeadsUpBytes
		if over <= 0 {
			return data, nil
		}
		if len(h.Seen)+len(h.Given) == 0 {
			return nil, fmt.Errorf("the heads-up file is over %d bytes with no keys", maxHeadsUpBytes)
		}
		// Drop at least the excess, counting each key's own encoding.
		for over > 0 && len(h.Seen)+len(h.Given) > 0 {
			list := &h.Seen
			if len(h.Given) > len(h.Seen) {
				list = &h.Given
			}
			k, err := encodeJSON((*list)[0])
			if err != nil {
				return nil, err
			}
			over -= len(k) + 1 // and its comma
			*list = (*list)[1:]
		}
	}
}

// encodeJSON is v as compact JSON, with <, > and & as they are: an escape
// would take six bytes for one.
func encodeJSON(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("encode: %w", err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// newest is the last maxHeadsUpKeys of keys.
func newest(keys []OverlapKey) []OverlapKey {
	return keys[max(0, len(keys)-maxHeadsUpKeys):]
}
