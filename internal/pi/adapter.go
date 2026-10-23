package pi

// The Pi streaming adapter. It lives here until the CLI's transcript package
// has one (then it moves there as NewPiAdapter, and this file is deleted):
// it imports only the CLI's transcript packages and the standard library.

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/entireio/cli/transcript"
	"github.com/entireio/cli/transcript/pijsonl"
)

// maxLine is the CLI's Pi scanner limit: a line of maxLine bytes or more
// before its newline makes transcript.Convert fail. Such a line is skipped
// whole.
const maxLine = 10 << 20

// Adapter turns a Pi session transcript into transcript records as it is
// written. Pi sessions are trees (every entry has an id and a parentId;
// /tree and branching continue from an earlier entry), and the conversation
// is the active branch: the path from the last message entry to the root.
// After any complete line, folding every record fed so far with
// transcript.Folder equals transcript.Convert of the bytes so far, for
// transcripts as Pi (session version 3) writes them: unique entry IDs, and
// lines under maxLine. That holds however the bytes were chunked.
//
// Each message is keyed by its entry ID and sent whole (OpMessage), with its
// tool calls' results spliced in as Convert does; it is sent again when a
// result it shows changes (one arrives, or a branch switch leaves it
// behind), and dropped (OpDrop) when it leaves the active branch. An
// OpMessage on a dropped key restores it where it was first created, so
// returning to an earlier branch needs no new keys. Like the CLI's other
// adapters, it must be fed from the first line.
type Adapter struct {
	pending  []byte // bytes after the last newline fed
	skipping bool   // the line being read is maxLine or longer

	parent   map[string]string // every entry's parentId
	hasTree  bool              // some entry has a non-empty parentId
	tip      string            // the last message entry
	messages []string          // decoded message entries, in file order
	entries  map[string]*message
	// sent is, for each message sent and not dropped since, the results it
	// was sent with (see resultsKey); dropped marks the dropped ones.
	sent    map[string]string
	dropped map[string]bool
}

// message is one decoded message entry, with what reconcile needs of it
// worked out once.
type message struct {
	entry  pijsonl.Entry
	calls  []string    // its tool call IDs, in order
	empty  bool        // compactPi emits nothing for it, whatever the results
	result *toolResult // a toolResult entry's result
}

// NewAdapter returns an adapter for one Pi transcript, to be fed from its
// first line.
func NewAdapter() *Adapter {
	return &Adapter{
		parent:  map[string]string{},
		entries: map[string]*message{},
		sent:    map[string]string{},
		dropped: map[string]bool{},
	}
}

// Feed returns the records of the complete lines in chunk (with the bytes
// kept from earlier calls).
func (a *Adapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for len(chunk) > 0 {
		i := bytes.IndexByte(chunk, '\n')
		if i < 0 {
			a.keep(chunk)
			return out
		}
		part := chunk[:i]
		chunk = chunk[i+1:]
		if a.skipping || len(a.pending)+len(part) >= maxLine {
			a.pending, a.skipping = a.pending[:0], false
			continue
		}
		a.pending = append(a.pending, part...)
		out = append(out, a.line(a.pending)...) // line keeps no reference to it
		a.pending = a.pending[:0]
	}
	return out
}

// keep buffers the start of an incomplete line, or drops it once it reaches
// maxLine.
func (a *Adapter) keep(part []byte) {
	if a.skipping || len(a.pending)+len(part) >= maxLine {
		a.pending, a.skipping = a.pending[:0], true
		return
	}
	a.pending = append(a.pending, part...)
}

// node is how pijsonl.ResolveActiveBranch reads an entry.
type node struct {
	Type     string  `json:"type"`
	ID       string  `json:"id"`
	ParentID *string `json:"parentId"`
}

// line reads one complete line: the tree and the tip as ResolveActiveBranch
// reads them, the message as compactPi decodes it.
func (a *Adapter) line(line []byte) []transcript.Record {
	line = bytes.TrimSuffix(line, []byte("\r"))
	var n node
	if json.Unmarshal(line, &n) != nil || n.ID == "" {
		return nil
	}
	if n.ParentID != nil {
		a.parent[n.ID] = *n.ParentID
		if *n.ParentID != "" {
			a.hasTree = true
		}
	}
	if n.Type == pijsonl.EntryTypeMessage {
		a.tip = n.ID
		var e pijsonl.Entry
		if json.Unmarshal(line, &e) == nil {
			if _, seen := a.entries[n.ID]; !seen {
				a.messages = append(a.messages, n.ID)
			}
			a.entries[n.ID] = decode(e)
		}
	}
	return a.reconcile()
}

// decode works out once what reconcile needs of a message entry.
func decode(e pijsonl.Entry) *message {
	m := &message{entry: e}
	switch e.Message.Role {
	case pijsonl.RoleToolResult:
		if e.Message.ToolCallID != "" {
			m.result = &toolResult{Output: resultOutput(e.Message.Content), Status: resultStatus(e.Message.IsError)}
		}
		m.empty = true
	case pijsonl.RoleAssistant:
		var items []pijsonl.ContentItem
		if pijsonl.DecodeStringContent(e.Message.Content) == "" && json.Unmarshal(e.Message.Content, &items) == nil {
			for _, it := range items {
				if it.Type == "toolCall" {
					m.calls = append(m.calls, it.ID)
				}
			}
		}
		_, ok := record(e, nil)
		m.empty = !ok
	default:
		_, ok := record(e, nil)
		m.empty = !ok
	}
	return m
}

// reconcile sends what changed on the active branch: drops for messages
// that left it, and every message on it not sent, or sent with other
// results than it shows now. Results are what Convert splices in: per tool
// call ID, the last toolResult entry on the active branch.
func (a *Adapter) reconcile() []transcript.Record {
	active := a.activeBranch()
	on := func(id string) bool { return active == nil || active[id] }
	supplier := map[string]string{} // tool call ID → the toolResult entry giving its result
	for _, id := range a.messages {
		if m := a.entries[id]; m.result != nil && on(id) {
			supplier[m.entry.Message.ToolCallID] = id
		}
	}
	var out []transcript.Record
	for _, id := range a.messages {
		m := a.entries[id]
		if m.empty {
			continue
		}
		last, wasSent := a.sent[id]
		if !on(id) {
			if wasSent && !a.dropped[id] {
				out = append(out, transcript.Record{Op: transcript.OpDrop, ID: id})
				a.dropped[id] = true
			}
			continue
		}
		key := resultsKey(m.calls, supplier)
		if wasSent && !a.dropped[id] && last == key {
			continue
		}
		results := map[string]toolResult{}
		for _, call := range m.calls {
			if s, ok := supplier[call]; ok {
				results[call] = *a.entries[s].result
			}
		}
		r, ok := record(m.entry, results)
		if !ok {
			continue
		}
		a.sent[id], a.dropped[id] = key, false
		out = append(out, r)
	}
	return out
}

// resultsKey names the results a message with these tool calls shows: the
// toolResult entry supplying each call's, if any.
func resultsKey(calls []string, supplier map[string]string) string {
	if len(calls) == 0 {
		return ""
	}
	parts := make([]string, len(calls))
	for i, call := range calls {
		parts[i] = supplier[call]
	}
	return strings.Join(parts, "\x00")
}

// activeBranch is ResolveActiveBranch's set: the entries from the tip to the
// root, or nil (every message is active) while there is no tree.
func (a *Adapter) activeBranch() map[string]bool {
	if !a.hasTree || a.tip == "" {
		return nil
	}
	active := map[string]bool{}
	for cur := a.tip; cur != ""; {
		if active[cur] {
			break // a cycle
		}
		active[cur] = true
		p, ok := a.parent[cur]
		if !ok {
			break
		}
		cur = p
	}
	return active
}

// The compact blocks, in compactPi's field order (the fold keeps an
// OpMessage's content as sent, so the order must match Convert's).
type (
	toolResult struct {
		Output string `json:"output"`
		Status string `json:"status"`
	}
	userBlock struct {
		Text string `json:"text"`
	}
	textBlock struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	toolUseBlock struct {
		Type   string      `json:"type"`
		ID     string      `json:"id,omitempty"`
		Name   string      `json:"name"`
		Input  any         `json:"input"`
		Result *toolResult `json:"result,omitempty"`
	}
)

// record is entry's OpMessage, with results spliced into its tool calls;
// false when compactPi emits nothing for it (another role, or no content).
func record(e pijsonl.Entry, results map[string]toolResult) (transcript.Record, bool) {
	var blocks []any
	switch e.Message.Role {
	case pijsonl.RoleUser:
		blocks = userBlocks(e.Message.Content)
	case pijsonl.RoleAssistant:
		blocks = assistantBlocks(e.Message.Content, results)
	default:
		return transcript.Record{}, false
	}
	if len(blocks) == 0 {
		return transcript.Record{}, false
	}
	content, err := json.Marshal(blocks)
	if err != nil {
		return transcript.Record{}, false
	}
	r := transcript.Record{Op: transcript.OpMessage, ID: e.ID, Role: e.Message.Role, TS: timestamp(e.Timestamp), Content: content}
	if e.Message.Role == pijsonl.RoleAssistant {
		r.SourceID = e.ID // compactPi writes the ID on assistant lines only
		if u := e.Message.Usage; u != nil {
			r.InputTokens, r.OutputTokens = u.Input, u.Output
		}
	}
	return r, true
}

func userBlocks(raw json.RawMessage) []any {
	if text := pijsonl.DecodeStringContent(raw); text != "" {
		return []any{userBlock{text}}
	}
	var items []pijsonl.ContentItem
	if json.Unmarshal(raw, &items) != nil {
		return nil
	}
	var blocks []any
	for _, it := range items {
		if it.Type == pijsonl.ContentTypeText && it.Text != "" {
			blocks = append(blocks, userBlock{it.Text})
		}
	}
	return blocks
}

func assistantBlocks(raw json.RawMessage, results map[string]toolResult) []any {
	if text := pijsonl.DecodeStringContent(raw); text != "" {
		return []any{textBlock{pijsonl.ContentTypeText, text}}
	}
	var items []pijsonl.ContentItem
	if json.Unmarshal(raw, &items) != nil {
		return nil
	}
	var blocks []any
	for _, it := range items {
		switch it.Type {
		case pijsonl.ContentTypeText:
			if it.Text != "" {
				blocks = append(blocks, textBlock{pijsonl.ContentTypeText, it.Text})
			}
		case "toolCall":
			b := toolUseBlock{Type: "tool_use", ID: it.ID, Name: toolName(it.Name), Input: arguments(it.Arguments)}
			if r, ok := results[it.ID]; ok {
				b.Result = &r
			}
			blocks = append(blocks, b)
		}
	}
	return blocks
}

// The CLI's unexported Pi helpers (transcript/pi.go), re-implemented
// identically; the fold tests pin them.

// toolName is piNormalizeToolName.
func toolName(name string) string {
	switch name {
	case "edit":
		return "Edit"
	case "read":
		return "Read"
	case "write":
		return "Write"
	}
	return name
}

// arguments is piDecodeArguments.
func arguments(raw json.RawMessage) any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return map[string]any{}
	}
	return v
}

// resultOutput is piDecodeResultOutput.
func resultOutput(raw json.RawMessage) string {
	if text := pijsonl.DecodeStringContent(raw); text != "" {
		return text
	}
	var items []pijsonl.ContentItem
	if json.Unmarshal(raw, &items) == nil {
		var texts []string
		for _, it := range items {
			if it.Type == pijsonl.ContentTypeText && it.Text != "" {
				texts = append(texts, it.Text)
			}
		}
		if len(texts) > 0 {
			return strings.Join(texts, "\n")
		}
	}
	var v any
	if json.Unmarshal(raw, &v) == nil {
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
	}
	return string(raw)
}

// resultStatus is piResultStatus.
func resultStatus(isError bool) string {
	if isError {
		return transcript.ToolStatusError
	}
	return transcript.ToolStatusSuccess
}

// timestamp is piTimestampJSON.
func timestamp(ts string) json.RawMessage {
	if ts == "" {
		return nil
	}
	b, err := json.Marshal(ts)
	if err != nil {
		return nil
	}
	return b
}
