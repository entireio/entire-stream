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

// lineScan reads one file's complete lines once as it grows, for what the
// follow needs of them: whether a turn runs (the last turn mark read:
// task_started, task_complete or turn_aborted) and the subagents its
// lines spawn (spawnOf), kept until taken. A Codex that writes no turn
// marks (another format) never has one running: the follow ends as it
// did before.
type lineScan struct {
	off     int64   // bytes read, always up to a newline
	running bool    // the last turn mark read was task_started
	spawns  []spawn // the subagents the lines read spawn, not taken yet
}

// update reads f's complete lines from where the last update stopped. A
// file that hasn't grown isn't read; one shorter than what was read
// (rewritten) is read from its start (one rewritten as long or longer is
// told by its first bytes: headPrint). A line longer than maxSpawnLine
// names no spawn (its turn mark is read from its first turnPrefix bytes);
// a partial last line is read again once complete. An error leaves what
// was read.
func (s *lineScan) update(f *os.File) error {
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("codex: read a session's file: %w", err)
	}
	switch size := st.Size(); {
	case size == s.off:
		return nil
	case size < s.off: // rewritten: read it again
		s.off, s.running = 0, false
	}
	if _, err := f.Seek(s.off, io.SeekStart); err != nil {
		return fmt.Errorf("codex: read a session's file: %w", err)
	}
	r := bufio.NewReaderSize(f, 64*1024)
	var line []byte // the line so far, up to maxSpawnLine (its first part at least: more than turnPrefix)
	var n int64     // the line's bytes so far
	for {
		part, err := r.ReadSlice('\n')
		n += int64(len(part))
		if n <= maxSpawnLine {
			line = append(line, part...)
		}
		if err == nil { // a complete line
			s.read(line, n <= maxSpawnLine)
			s.off += n
			line, n = line[:0], 0
			continue
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) { // a partial line is read again when complete
			return nil
		}
		return fmt.Errorf("codex: read a session's file: %w", err)
	}
}

// read notes one complete line (whole: all of it, else its start).
func (s *lineScan) read(line []byte, whole bool) {
	switch turnKind(line[:min(len(line), turnPrefix)]) {
	case "task_started":
		s.running = true
	case "task_complete", "turn_aborted":
		s.running = false
	}
	if sp, ok := spawnOf(line); ok && whole {
		s.spawns = append(s.spawns, sp)
	}
}

// take returns the spawns read since the last take, in order.
func (s *lineScan) take() []spawn {
	sp := s.spawns
	s.spawns = nil
	return sp
}

// fileScans are the lineScans of a session's files (a rolloutChain's),
// each with its first bytes as read: a file rewritten from its start, even
// longer, is read again from it. A turn may still run in an earlier file
// when a continuation appears.
type fileScans struct {
	files map[chainFile]*fileScan
}

type fileScan struct {
	lines lineScan
	head  headPrint
}

// update reads what files (opened with open) gained since the last update
// and returns whether a turn runs in any and how many bytes of them were
// read in all: what grew shows as read growing. An error leaves what a
// file had; the others are read all the same.
func (fs *fileScans) update(files []chainFile, open func(chainFile) (*os.File, error)) (running bool, read int64, err error) {
	if fs.files == nil {
		fs.files = map[chainFile]*fileScan{}
	}
	for _, cf := range files {
		key := chainFile{day: cf.day, name: cf.name}
		s := fs.files[key]
		if s == nil {
			s = &fileScan{}
			fs.files[key] = s
		}
		if uerr := s.update(cf, open); uerr != nil && err == nil {
			err = uerr
		}
		running = running || s.lines.running
		read += s.lines.off
	}
	return running, read, err
}

func (s *fileScan) update(cf chainFile, open func(chainFile) (*os.File, error)) error {
	f, err := open(cf)
	if err != nil {
		return fmt.Errorf("codex: read a session's file: %w", err)
	}
	defer f.Close()
	if s.head.changed(f) { // rewritten from its start: read again from it
		s.lines, s.head = lineScan{spawns: s.lines.spawns}, headPrint{}
	}
	err = s.lines.update(f)
	s.head.note(f, s.lines.off)
	return err
}

// take returns the spawns read in files since the last take, in order.
func (fs *fileScans) take(files []chainFile) []spawn {
	var sp []spawn
	for _, cf := range files {
		if s := fs.files[chainFile{day: cf.day, name: cf.name}]; s != nil {
			sp = append(sp, s.lines.take()...)
		}
	}
	return sp
}
