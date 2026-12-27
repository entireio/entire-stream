package devin

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// dropKey is the one key of a drop line, {"entireStreamDrop":"<message id>"}:
// the message left the conversation (the user went back to an earlier one).
const dropKey = "entireStreamDrop"

// adapter reads a session log. A snapshot line sends its message whole
// (OpMessage), replacing the one sent before, unless nothing changed; a
// drop line hides its message, which a later snapshot restores. Any other
// line is ignored. Fed from line 1, it gives the same records every time.
type adapter struct {
	sent map[string][sha256.Size]byte // the record last sent of each message shown
}

func newAdapter() *adapter { return &adapter{sent: map[string][sha256.Size]byte{}} }

// NewAdapter returns the adapter that reads a session log, for a tool that
// replays one (stream-replay).
func NewAdapter() sessionsource.Adapter { return newAdapter() }

// Feed reads complete lines (sessionsource feeds one at a time).
func (a *adapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for line := range bytes.Lines(chunk) {
		if id, ok := dropped(line); ok {
			if _, shown := a.sent[id]; shown {
				delete(a.sent, id)
				out = append(out, transcript.Record{Op: transcript.OpDrop, ID: id})
			}
			continue
		}
		r, ok := record(line)
		if !ok {
			continue
		}
		enc, err := json.Marshal(r)
		if err != nil {
			continue
		}
		digest := sha256.Sum256(enc)
		if last, shown := a.sent[r.ID]; shown && last == digest {
			continue
		}
		a.sent[r.ID] = digest
		out = append(out, r)
	}
	return out
}

// textBlock is a transcript's text block; a user's has no type.
type textBlock struct {
	Type string `json:"type,omitempty"`
	Text string `json:"text"`
}

// record is a snapshot line's record; false for any other line.
func record(line []byte) (transcript.Record, bool) {
	var s snapshot
	if json.Unmarshal(line, &s) != nil || s.ID == "" {
		return transcript.Record{}, false
	}
	r := transcript.Record{Op: transcript.OpMessage, ID: s.ID, Usage: s.Usage}
	blocks := []any{}
	switch s.Role {
	case roleUser:
		r.Role = transcript.TypeUser
		blocks = append(blocks, textBlock{Text: s.Text})
	case roleAssistant:
		r.Role, r.SourceID = transcript.TypeAssistant, s.ID
		if s.Text != "" {
			blocks = append(blocks, textBlock{Type: transcript.ContentTypeText, Text: s.Text})
		}
		for _, t := range s.Tools {
			blocks = append(blocks, t)
		}
	default:
		return transcript.Record{}, false
	}
	if s.TS != "" {
		ts, err := json.Marshal(s.TS)
		if err != nil {
			return transcript.Record{}, false
		}
		r.TS = ts
	}
	if len(blocks) == 0 && s.Usage != nil {
		return r, true // no content: its usage still has a line
	}
	content, err := json.Marshal(blocks)
	if err != nil {
		return transcript.Record{}, false
	}
	r.Content = content
	return r, true
}

// dropped is the message a drop line drops.
func dropped(line []byte) (string, bool) {
	if !bytes.HasPrefix(bytes.TrimSpace(line), []byte(`{"`+dropKey+`"`)) {
		return "", false
	}
	var m map[string]string
	if json.Unmarshal(line, &m) != nil || len(m) != 1 || m[dropKey] == "" {
		return "", false
	}
	return m[dropKey], true
}
