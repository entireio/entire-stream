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
//
// A line that only grows the active branch (the usual case: a message whose
// parent is the tip, perhaps through entries that are not messages) is read
// without going over the whole tree, so reading a long session that only
// grew takes linear time; any other line reconciles the whole tree. So
// does every line while there is no tree yet (no non-empty parentId), which
// Pi (session version 3) has only for its first line or two.
type Adapter struct {
	pending  []byte // bytes after the last newline fed
	skipping bool   // the line being read is maxLine or longer

	parent   map[string]string // every entry's parentId
	hasTree  bool              // some entry has a non-empty parentId
	tip      string            // the last message entry
	messages []string          // decoded message entries, in file order
	entries  map[string]*message
	// sent is, for each message sent and not dropped since, the results it
	// was sent with (see resultsKey). After any line, every active message
	// compactPi emits something for is in it, with the results it shows
	// now: grow relies on that to send only what the line changes.
	sent map[string]string

	// What the last reconcile worked out, kept up to date while the branch
	// only grows: the active branch (nil: no tree, so nothing grows it),
	// each tool call ID's supplier (see reconcile), and the messages with
	// each tool call ID, in file order.
	active   map[string]bool
	supplier map[string]string
	owners   map[string][]string
	// above holds some of the entries that are not messages and descend
	// from the tip through such entries only: those grow read since the tip
	// last moved. A message under one of them grows the branch too.
	// reconcile clears it without rebuilding it, which only costs a full
	// reconcile for a message under an entry it forgot.
	above map[string]bool
}

// message is one decoded message entry, with what reconcile needs of it
// worked out once.
type message struct {
	entry  pijsonl.Entry
	calls  []string    // its tool call IDs, in order
	empty  bool        // compactPi emits nothing for it, whatever the results
	result *toolResult // a toolResult entry's result (its content is not kept)
}

// NewAdapter returns an adapter for one Pi transcript, to be fed from its
// first line.
func NewAdapter() *Adapter {
	return &Adapter{
		parent:   map[string]string{},
		entries:  map[string]*message{},
		sent:     map[string]string{},
		supplier: map[string]string{},
		owners:   map[string][]string{},
		above:    map[string]bool{},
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
	if out, ok := a.grow(line, n); ok {
		return out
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

// grow reads a line that only grows the active branch, if n's is one. A
// message n under the tip (directly, or through entries in above) becomes
// the tip: the active branch is as it was, plus n and the entries in above
// it descends through. Any other entry leaves the tip and the active branch
// as they were (it may join above). That needs a tree and a tip (so the
// active branch is the walk from the tip), and n's ID in neither entries nor
// parent (so no parentId changes; an ID seen only on an entry without a
// parentId passes, but that is a duplicate, outside the promise), nor
// reached by the walk (an entry whose parent was unknown ends the walk; it
// is in the active branch). Then only n can need sending, or, for a
// toolResult, the active messages with its tool call ID: it supplies their
// result now, as the last on the branch. False leaves n unread, for line to
// reconcile.
func (a *Adapter) grow(line []byte, n node) ([]transcript.Record, bool) {
	if a.active == nil || n.ParentID == nil || a.active[n.ID] || a.entries[n.ID] != nil {
		return nil, false
	}
	if _, seen := a.parent[n.ID]; seen {
		return nil, false
	}
	p := *n.ParentID
	under := p != "" && (p == a.tip || a.above[p])
	if n.Type != pijsonl.EntryTypeMessage {
		a.parent[n.ID] = p
		if under {
			a.above[n.ID] = true
		}
		return nil, true // the tip and the branch stay
	}
	var e pijsonl.Entry
	if !under || json.Unmarshal(line, &e) != nil {
		return nil, false
	}
	a.parent[n.ID], a.tip = p, n.ID
	for cur := p; a.above[cur]; cur = a.parent[cur] {
		a.active[cur] = true
	}
	clear(a.above)
	a.active[n.ID] = true
	m := a.add(n.ID, e)
	if m.result == nil {
		if r, ok := a.send(n.ID, m); ok {
			return []transcript.Record{r}, true
		}
		return nil, true
	}
	call := m.entry.Message.ToolCallID
	a.supplier[call] = n.ID
	var out []transcript.Record
	for _, id := range a.owners[call] {
		if a.active[id] {
			if r, ok := a.send(id, a.entries[id]); ok {
				out = append(out, r)
			}
		}
	}
	return out, true
}

// add decodes a message entry not seen before.
func (a *Adapter) add(id string, e pijsonl.Entry) *message {
	m := decode(e)
	a.messages = append(a.messages, id)
	a.entries[id] = m
	a.own(id, m)
	return m
}

// own lists m under each of its tool call IDs.
func (a *Adapter) own(id string, m *message) {
	for _, call := range m.calls {
		if ids := a.owners[call]; len(ids) == 0 || ids[len(ids)-1] != id {
			a.owners[call] = append(ids, id)
		}
	}
}

// decode works out once what reconcile needs of a message entry.
func decode(e pijsonl.Entry) *message {
	m := &message{entry: e}
	switch e.Message.Role {
	case pijsonl.RoleToolResult:
		if e.Message.ToolCallID != "" {
			m.result = &toolResult{Output: resultOutput(e.Message.Content), Status: resultStatus(e.Message.IsError)}
		}
		m.entry.Message.Content = nil // only the call ID and result are needed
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
// call ID, the last toolResult entry on the active branch (its supplier).
// It works out again what grow keeps up to date.
func (a *Adapter) reconcile() []transcript.Record {
	a.active = a.activeBranch()
	on := func(id string) bool { return a.active == nil || a.active[id] }
	clear(a.supplier)
	clear(a.owners)
	clear(a.above)
	for _, id := range a.messages {
		m := a.entries[id]
		if m.result != nil && on(id) {
			a.supplier[m.entry.Message.ToolCallID] = id
		}
		a.own(id, m)
	}
	var out []transcript.Record
	for _, id := range a.messages {
		m := a.entries[id]
		if m.empty {
			continue
		}
		if !on(id) {
			if _, wasSent := a.sent[id]; wasSent {
				out = append(out, transcript.Record{Op: transcript.OpDrop, ID: id})
				delete(a.sent, id)
			}
			continue
		}
		if r, ok := a.send(id, m); ok {
			out = append(out, r)
		}
	}
	return out
}

// send is the OpMessage for active message m, unless it was sent with the
// results it shows now (or compactPi emits nothing for it).
func (a *Adapter) send(id string, m *message) (transcript.Record, bool) {
	key := resultsKey(m.calls, a.supplier)
	if last, wasSent := a.sent[id]; wasSent && last == key {
		return transcript.Record{}, false
	}
	results := map[string]toolResult{}
	for _, call := range m.calls {
		if s, ok := a.supplier[call]; ok {
			results[call] = *a.entries[s].result
		}
	}
	r, ok := record(m.entry, results)
	if !ok {
		return transcript.Record{}, false
	}
	a.sent[id] = key
	return r, true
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
