package codex

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// eventMsg is the rollout line type of Codex's events, turn marks included.
const eventMsg = "event_msg"

// turnPrefix is how much of a line turnKind reads: a turn's mark (an
// event_msg line whose payload's type is task_started, task_complete or
// turn_aborted) names both types within its first fields, while a
// task_complete can run long (it carries the turn's last message).
const turnPrefix = 4096

// turnKind is the turn mark (task_started, task_complete or turn_aborted)
// an event_msg line names, from the line's start (up to turnPrefix bytes,
// its fields in any order), or "" for any other line. A line whose own
// type is out of reach (after a payload longer than the prefix) counts by
// its payload's type: only Codex's events have payloads of those types. A
// line of another type quoting a mark is never one: only the line's own
// fields are read.
func turnKind(line []byte) string {
	d := json.NewDecoder(bytes.NewReader(line))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return ""
	}
	var typ, payload string
read:
	for (typ == "" || payload == "") && d.More() {
		key, err := d.Token()
		if err != nil {
			break
		}
		switch key {
		case "type":
			if d.Decode(&typ) != nil {
				typ = ""
				break read
			}
			if typ != eventMsg {
				return ""
			}
		case "payload":
			var whole bool
			if payload, whole = payloadType(d); !whole {
				break read // the line's later fields are out of reach
			}
		default:
			var skip json.RawMessage
			if d.Decode(&skip) != nil {
				break read
			}
		}
	}
	switch payload {
	case "task_started", "task_complete", "turn_aborted":
		if typ == eventMsg || typ == "" {
			return payload
		}
	}
	return ""
}

// payloadType reads the payload object's type, d at its start, then the
// rest of the object: whole reports it was read to its end within what d
// holds (else the line's later fields are out of reach). typ is "" when
// the payload isn't an object or its type doesn't come within d.
func payloadType(d *json.Decoder) (typ string, whole bool) {
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return "", false
	}
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return typ, false
		}
		if key == "type" && typ == "" {
			if d.Decode(&typ) != nil {
				return "", false
			}
			continue
		}
		var skip json.RawMessage
		if d.Decode(&skip) != nil {
			return typ, false
		}
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') {
		return typ, false
	}
	return typ, true
}

// turns tells whether a turn of the session is still running, from the
// task_started, task_complete and turn_aborted lines of each of its files
// (a turn may still run in an earlier file when a continuation appears),
// each line read once as the files grow. A Codex that writes none
// (another format) never has one running: the follow ends as it did
// before.
type turns struct {
	files map[chainFile]*turnState
}

// update reads what files (opened with open) gained since the last update
// and returns whether a turn runs in any and how many bytes of them were
// read in all: what grew shows as read growing. An error leaves what a
// file had.
func (ts *turns) update(files []chainFile, open func(chainFile) (*os.File, error)) (running bool, read int64, err error) {
	if ts.files == nil {
		ts.files = map[chainFile]*turnState{}
	}
	for _, cf := range files {
		key := chainFile{day: cf.day, name: cf.name}
		t := ts.files[key]
		if t == nil {
			t = &turnState{}
			ts.files[key] = t
		}
		if uerr := t.update(cf, open); uerr != nil && err == nil {
			err = uerr
		}
		running = running || t.running
		read += t.off
	}
	return running, read, err
}

// turnState is one file's part of turns.
type turnState struct {
	off     int64 // bytes read, always up to a newline
	running bool  // the last mark read was task_started
}

// update reads file's complete lines (opened with open) from where the
// last update stopped; a file rewritten shorter is read from its start.
func (t *turnState) update(file chainFile, open func(chainFile) (*os.File, error)) error {
	f, err := open(file)
	if err != nil {
		return fmt.Errorf("codex: read the session's turns: %w", err)
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.Size() < t.off { // rewritten: read it again
		t.off, t.running = 0, false
	}
	if _, err := f.Seek(t.off, io.SeekStart); err != nil {
		return fmt.Errorf("codex: read the session's turns: %w", err)
	}
	r := bufio.NewReaderSize(f, 64*1024)
	var head []byte // the line's start, up to turnPrefix bytes
	var n int64     // the line's bytes so far
	for {
		part, err := r.ReadSlice('\n')
		if len(head) < turnPrefix {
			head = append(head, part[:min(len(part), turnPrefix-len(head))]...)
		}
		n += int64(len(part))
		if err == nil { // a complete line
			switch turnKind(head) {
			case "task_started":
				t.running = true
			case "task_complete", "turn_aborted":
				t.running = false
			}
			t.off += n
			head, n = head[:0], 0
			continue
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) { // a partial line is read again when complete
			return nil
		}
		return fmt.Errorf("codex: read the session's turns: %w", err)
	}
}
