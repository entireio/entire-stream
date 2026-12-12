package claude

import (
	"bytes"
	"encoding/json"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// formatQueued is the stream format's tag (Transcript.FormatTag) of a
// Claude session whose queued prompts are sent as user messages. A stream
// recorded before (no tag) starts again once from seq 1: resumed, its
// later events would otherwise be renumbered.
const formatQueued = "claude/2"

// queuedMarker is in every line that holds a queued_command attachment;
// pluginPromptMarker is in every line written from a plugin-submitted prompt.
// A byte search skips other lines without parsing them.
var (
	queuedMarker       = []byte("queued_command")
	pluginPromptMarker = []byte("pluginPrompt")
)

// adapter is the CLI's Claude adapter, fed each prompt Claude took from
// its queue mid-turn as the user entry it would otherwise have been.
type adapter struct {
	inner   *transcript.JSONLAdapter
	partial []byte // an incomplete line, held until its newline is fed
}

// NewAdapter returns the adapter of a Claude transcript: the CLI's
// transcript.NewClaudeAdapter, with each queued prompt (queuedAsUser) a
// user message where Claude took it.
func NewAdapter() sessionsource.Adapter {
	return &adapter{inner: transcript.NewClaudeAdapter()}
}

// Feed reads chunk's complete lines (sessionsource feeds one at a time) and
// holds an incomplete one until a later chunk completes it, so the records
// depend only on the bytes fed, not on how they were chunked.
func (a *adapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for len(chunk) > 0 {
		i := bytes.IndexByte(chunk, '\n')
		if i < 0 {
			a.partial = append(a.partial, chunk...)
			break
		}
		line := chunk[:i+1]
		chunk = chunk[i+1:]
		if len(a.partial) > 0 {
			line = append(a.partial, line...)
			a.partial = nil
		}
		out = append(out, a.inner.Feed(normalizeLine(line))...)
	}
	return out
}

// Export is src with each queued prompt a user entry, as the adapter reads
// it: transcript.Convert of it is the fold of the adapter's records of src
// (stream-replay --check compares the server's snapshot with it).
func Export(src []byte) []byte {
	if !bytes.Contains(src, queuedMarker) && !bytes.Contains(src, pluginPromptMarker) {
		return src
	}
	out := make([]byte, 0, len(src))
	for line := range bytes.Lines(src) {
		out = append(out, normalizeLine(line)...)
	}
	return out
}

func normalizeLine(line []byte) []byte {
	return unwrapPluginPrompt(queuedAsUser(line))
}

// queuedEntry is what queuedAsUser reads of a transcript line.
type queuedEntry struct {
	Type       string          `json:"type"`
	UUID       string          `json:"uuid"`
	Timestamp  json.RawMessage `json:"timestamp"`
	Attachment struct {
		Type        string          `json:"type"`
		Prompt      json.RawMessage `json:"prompt"`
		CommandMode string          `json:"commandMode"`
	} `json:"attachment"`
}

// userEntry is the user entry queuedAsUser writes in a queued prompt's place.
type userEntry struct {
	Type      string          `json:"type"`
	UUID      string          `json:"uuid,omitempty"`
	Timestamp json.RawMessage `json:"timestamp,omitempty"`
	Message   struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"message"`
}

// queuedAsUser returns line, or, when it is a prompt the user typed while
// Claude was mid-turn, a user entry holding that prompt, on one line.
//
// Claude Code (2.1.295 to at least 2.1.339) absorbs such a prompt into the running turn: it
// writes no user entry for it, only an attachment
// {"type":"attachment","attachment":{"type":"queued_command","prompt":…,
// "commandMode":"prompt",…}} after the tool result it reached Claude with
// (between queue-operation enqueue and remove "absorbed_mid_turn"). The
// CLI's adapter drops attachments, so the answer would show without its
// prompt. A queued_command of another commandMode (a task notification:
// no one typed it) is left as it is, and so dropped. A prompt Claude takes
// as its own turn is a user entry already (queue-operation dequeue), with
// no such attachment.
//
// The entry keeps the line's uuid and timestamp (when the prompt was
// typed); the prompt, a string or text and image blocks (others are
// dropped), is its content. A
// prompt's line is still one line, so the line-derived keys of the lines
// after it don't change.
func queuedAsUser(line []byte) []byte {
	if !bytes.Contains(line, queuedMarker) {
		return line
	}
	var e queuedEntry
	if json.Unmarshal(line, &e) != nil || e.Type != "attachment" || e.Attachment.Type != "queued_command" ||
		e.Attachment.CommandMode != "prompt" {
		return line
	}
	p := bytes.TrimSpace(e.Attachment.Prompt)
	if len(p) == 0 || (p[0] != '"' && p[0] != '[') {
		return line
	}
	if p[0] == '[' {
		if p = typedBlocks(p); p == nil {
			return line
		}
	}
	u := userEntry{Type: transcript.TypeUser, UUID: e.UUID, Timestamp: e.Timestamp}
	u.Message.Role = transcript.TypeUser
	u.Message.Content = p
	b, err := json.Marshal(u)
	if err != nil {
		return line
	}
	if bytes.HasSuffix(line, []byte("\n")) {
		b = append(b, '\n')
	}
	return b
}

// pluginPromptEntry is what unwrapPluginPrompt reads of a Claude user entry
// created by a plugin's $.prompt.submit call.
type pluginPromptEntry struct {
	Type   string `json:"type"`
	Origin struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
	} `json:"origin"`
	PluginPrompt struct {
		Name string `json:"name"`
		Text string `json:"text"`
	} `json:"pluginPrompt"`
}

// unwrapPluginPrompt replaces Claude Code's synthetic plugin-prompt wrapper
// ("The entire-stream plugin sent a message: ...\n\nThis is how Claude Code
// surfaces a prompt...") with the raw prompt text from pluginPrompt.text, only
// for prompts submitted by the entire-stream plugin.
func unwrapPluginPrompt(line []byte) []byte {
	if !bytes.Contains(line, pluginPromptMarker) {
		return line
	}
	var e pluginPromptEntry
	if json.Unmarshal(line, &e) != nil ||
		e.Type != transcript.TypeUser ||
		e.Origin.Kind != "plugin" ||
		e.Origin.Name != "entire-stream" ||
		e.PluginPrompt.Name != "entire-stream" ||
		e.PluginPrompt.Text == "" {
		return line
	}
	var raw map[string]json.RawMessage
	if json.Unmarshal(line, &raw) != nil {
		return line
	}
	var msg map[string]json.RawMessage
	if json.Unmarshal(raw["message"], &msg) != nil {
		return line
	}
	content, err := json.Marshal(e.PluginPrompt.Text)
	if err != nil {
		return line
	}
	msg["content"] = content
	msgRaw, err := json.Marshal(msg)
	if err != nil {
		return line
	}
	raw["message"] = msgRaw
	b, err := json.Marshal(raw)
	if err != nil {
		return line
	}
	if bytes.HasSuffix(line, []byte("\n")) {
		b = append(b, '\n')
	}
	return b
}

// typedBlocks keeps the blocks a typed prompt can hold, text and images,
// so a queued prompt can't add, say, a tool_result to another tool call.
// It returns nil when none are left or the blocks don't parse.
func typedBlocks(p []byte) []byte {
	var blocks []json.RawMessage
	if json.Unmarshal(p, &blocks) != nil {
		return nil
	}
	kept := blocks[:0]
	for _, b := range blocks {
		var k struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(b, &k) == nil && (k.Type == "text" || k.Type == "image") {
			kept = append(kept, b)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	out, err := json.Marshal(kept)
	if err != nil {
		return nil
	}
	return out
}
