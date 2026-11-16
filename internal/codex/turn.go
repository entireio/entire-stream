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

// turnKind is the payload type of an event_msg line from its start (line,
// up to turnPrefix bytes), its fields in any order, or "" for any other
// line, or one whose types don't come within the prefix. A line of
// another type quoting a mark is never one: only the line's own fields
// are read.
func turnKind(line []byte) string {
	d := json.NewDecoder(bytes.NewReader(line))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return ""
	}
	var typ, payload string
	for d.More() && (typ == "" || payload == "") {
		key, err := d.Token()
		if err != nil {
			return ""
		}
		switch key {
		case "type":
			if d.Decode(&typ) != nil || typ != eventMsg {
				return ""
			}
		case "payload":
			var whole bool
			payload, whole = payloadType(d)
			switch {
			case payload == "":
				return ""
			case !whole && typ == eventMsg: // a long task_complete
				return payload
			case !whole: // the line's own type is out of reach
				return ""
			}
		default:
			var skip json.RawMessage
			if d.Decode(&skip) != nil {
				return ""
			}
		}
	}
	if typ != eventMsg {
		return ""
	}
	return payload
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

// turnState tells whether the session's last turn is still running, from
// the task_started, task_complete and turn_aborted lines of the session's
// last file, read once each as the file grows. A Codex that writes none
// (another format) is never running: the follow ends as it did before.
type turnState struct {
	file    chainFile // the file read: the session's last
	off     int64     // bytes read, always up to a newline
	running bool      // the last mark read was task_started
}

// update reads file's complete lines (opened with open) from where the
// last update stopped, from its start when file isn't the one read so far
// (a continuation: Codex saves a resumed session's turns to a new file),
// and returns whether a turn is running.
func (t *turnState) update(file chainFile, open func(chainFile) (*os.File, error)) (bool, error) {
	if file.day != t.file.day || file.name != t.file.name {
		*t = turnState{file: file}
	}
	f, err := open(file)
	if err != nil {
		return t.running, fmt.Errorf("codex: read the session's turns: %w", err)
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.Size() < t.off { // rewritten: read it again
		t.off, t.running = 0, false
	}
	if _, err := f.Seek(t.off, io.SeekStart); err != nil {
		return t.running, fmt.Errorf("codex: read the session's turns: %w", err)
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
			return t.running, nil
		}
		return t.running, fmt.Errorf("codex: read the session's turns: %w", err)
	}
}
