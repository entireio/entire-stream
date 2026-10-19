package streamobserver

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Pi session files are trees: every entry has an id and a parentId, and the
// conversation is the path from the newest entry (the leaf) back to the
// root. Moving in the tree (/tree) only moves Pi's in-memory leaf; the next
// entry written names the new leaf as its parent.

type piEntry struct {
	Type     string          `json:"type"`
	ID       string          `json:"id"`
	ParentID *string         `json:"parentId"`
	Cwd      string          `json:"cwd"`
	Summary  string          `json:"summary"`
	Message  json.RawMessage `json:"message"`
}

type piMessage struct {
	Role         string          `json:"role"`
	Content      json.RawMessage `json:"content"`
	Timestamp    int64           `json:"timestamp"`
	StopReason   string          `json:"stopReason"`
	ErrorMessage string          `json:"errorMessage"`
	ToolCallID   string          `json:"toolCallId"`
	ToolName     string          `json:"toolName"`
	IsError      bool            `json:"isError"`
	Details      json.RawMessage `json:"details"` // a tool's own record; read only for subagent results
}

type piBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text"`
	Thinking  string          `json:"thinking"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// piCall is an open tool call whose arguments name subagent tasks.
type piCall struct {
	id    string
	tasks []piTask
}

type piTask struct {
	agent, text string
	chain, used bool
}

// piClosed is a subagent tool call that got its result.
type piClosed struct {
	callID string
	failed bool
}

// piDecoder turns one Pi session's entries into ACP updates. Every update
// carries _meta.entire.entryId so the viewer can hide entries that leave the
// active branch and show them again when they return. parent, final and
// open grow with the session; accepted for the PoC (small per entry, one
// session's lifetime).
type piDecoder struct {
	session  string              // ACP session id (preview keys)
	parent   map[string]string   // entry id -> parent id ("" = root)
	sent     map[string][]object // updates sent per entry, for resending
	dropped  map[string]bool
	leaf     string // newest entry on the branch the viewer shows
	calls    []*piCall
	closed   []piClosed
	lastStop string          // stopReason of the newest assistant message
	final    map[string]bool // preview keys whose final message or tool result was sent
	open     map[string]bool // tool calls sent and still waiting for their result
	order    []string        // entries in sent, oldest first (resend limit)
	forgot   bool            // an entry was dropped from sent (resend limit reached)

	early      string // a new session's first prompt, sent before Pi wrote it to the file
	earlyEntry string // the file entry that prompt turned out to be (shown as piPromptID)
}

// piResendLimit bounds the updates kept for resending entries that return
// to the active branch (AGENTS.md: bounded memory). Older entries can't be
// resent; the observer reports that once.
const piResendLimit = 4096

func newPiDecoder(session string) *piDecoder {
	return &piDecoder{session: session, parent: map[string]string{}, sent: map[string][]object{}, dropped: map[string]bool{}, final: map[string]bool{}, open: map[string]bool{}}
}

// keep remembers an entry's updates for resending, within the limit.
func (d *piDecoder) keep(id string, updates []object) {
	d.sent[id] = updates
	d.order = append(d.order, id)
	if len(d.order) > piResendLimit {
		delete(d.sent, d.order[0])
		d.order = d.order[1:]
		d.forgot = true
	}
}

// piPreviewKey matches a live preview (the extension's message.timestamp)
// with the entry Pi later writes (its message.timestamp).
func piPreviewKey(session string, timestamp int64) string {
	return session + ":" + strconv.FormatInt(timestamp, 10)
}

// line decodes one session-file line. A parentId that isn't the current
// leaf is a tree move the extension didn't report (a missed Branch event):
// it is applied before the entry. A parent never read (a skipped entry)
// is not moved to: that would drop the whole branch shown.
func (d *piDecoder) line(line []byte) ([]object, error) {
	var e piEntry
	if err := json.Unmarshal(line, &e); err != nil {
		return nil, fmt.Errorf("decode Pi entry: %w", err)
	}
	if e.Type == "session" || e.ID == "" {
		return nil, nil
	}
	if _, seen := d.parent[e.ID]; seen {
		return nil, nil // already read (a re-read after a rewrite is refused earlier)
	}
	parent := ""
	if e.ParentID != nil {
		parent = *e.ParentID
	}
	var out []object
	if _, known := d.parent[parent]; parent != d.leaf && (known || parent == "") {
		out = d.move(parent)
	}
	d.parent[e.ID] = parent
	d.leaf = e.ID
	var updates []object
	switch e.Type {
	case "message":
		var err error
		if updates, err = d.message(e.Message); err != nil {
			return nil, err
		}
		if d.sentEarly(e.ID, e.Message, updates) {
			return out, nil
		}
	case "compaction":
		updates = []object{textUpdate("agent_message_chunk", "[context compacted]")}
	case "branch_summary":
		updates = []object{textUpdate("agent_message_chunk", "[branch summary] "+e.Summary)}
	}
	stamp(updates, e.ID)
	if len(updates) > 0 {
		d.keep(e.ID, updates)
	}
	return append(out, updates...), nil
}

// piPromptID is the entryId of a new session's first prompt sent before
// Pi wrote its file (so before its entry id was known). Pi's entry ids are
// hex and file-less children's are msg-N: no clash.
const piPromptID = "prompt"

// firstPrompt is a new session's first prompt (TurnStart), sent before Pi
// writes the file at the first answer. The file's matching entry is then
// not sent again.
func (d *piDecoder) firstPrompt(text string) object {
	d.early = text
	return earlyPrompt(text)
}

// sentEarly reports whether the first user message entry is the first
// prompt already sent (one text block, same text). It is kept for resending
// under piPromptID instead of being sent again. Other messages before it
// (a `!cmd` run first) leave the early prompt waiting.
func (d *piDecoder) sentEarly(id string, raw json.RawMessage, updates []object) bool {
	if d.early == "" {
		return false
	}
	text, ok := piPrompt(raw)
	if !ok {
		return false
	}
	early := d.early
	d.early = ""
	if len(updates) != 1 || text != early {
		return false
	}
	d.earlyEntry = id
	d.keep(id, []object{earlyPrompt(early)})
	return true
}

func earlyPrompt(text string) object {
	u := textUpdate("user_message_chunk", text)
	stamp([]object{u}, piPromptID)
	return u
}

// childMessage decodes a finished message a file-less subagent sent
// (message_end); n is its sequence number, which names the entry.
func (d *piDecoder) childMessage(raw json.RawMessage, n int) ([]object, error) {
	updates, err := d.message(raw)
	if err != nil {
		return nil, err
	}
	stamp(updates, "msg-"+strconv.Itoa(n))
	return updates, nil
}

func (d *piDecoder) message(raw json.RawMessage) ([]object, error) {
	var m piMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("decode Pi message: %w", err)
	}
	switch m.Role {
	case roleUser:
		var text string
		if json.Unmarshal(m.Content, &text) == nil {
			return []object{textUpdate("user_message_chunk", text)}, nil
		}
		blocks, err := piBlocks(m.Content)
		if err != nil {
			return nil, err
		}
		var out []object
		for _, b := range blocks {
			switch b.Type {
			case contentText:
				out = append(out, textUpdate("user_message_chunk", b.Text))
			case "image":
				out = append(out, textUpdate("user_message_chunk", "[image omitted by observer]"))
			}
		}
		return out, nil
	case roleAssistant:
		d.lastStop = m.StopReason
		blocks, err := piBlocks(m.Content)
		if err != nil {
			return nil, err
		}
		var out []object
		for _, b := range blocks {
			switch b.Type {
			case contentText:
				out = append(out, textUpdate("agent_message_chunk", b.Text))
			case contentThinking:
				out = append(out, textUpdate("agent_thought_chunk", b.Thinking))
			case "toolCall":
				if b.ID == "" {
					continue
				}
				u := object{fieldSessionUpdate: "tool_call", fieldToolCallID: b.ID, "title": b.Name, fieldKind: "other", fieldStatus: statusInProgress}
				if len(b.Arguments) > 0 {
					u["rawInput"] = b.Arguments
				}
				out = append(out, u)
				d.open[b.ID] = true
				if b.Name == piSubagentTool {
					d.openCall(b.ID, b.Arguments)
				}
			}
		}
		if m.StopReason == stopError && m.ErrorMessage != "" {
			out = append(out, textUpdate("agent_message_chunk", "[error] "+m.ErrorMessage))
		}
		key := piPreviewKey(d.session, m.Timestamp)
		d.final[key] = true
		for _, u := range out {
			setEntireMeta(u, "replaces", key)
		}
		return out, nil
	case "toolResult":
		if m.ToolCallID == "" {
			return nil, nil
		}
		d.closeCall(m.ToolCallID, m.IsError)
		d.final[m.ToolCallID] = true // a tool preview's key is its toolCallId
		delete(d.open, m.ToolCallID)
		status := statusCompleted
		if m.IsError {
			status = "failed"
		}
		u := object{fieldSessionUpdate: updateToolCallUpdate, fieldToolCallID: m.ToolCallID, fieldStatus: status}
		if len(m.Content) > 0 {
			u["rawOutput"] = m.Content
			u[fieldContent] = []object{{fieldType: fieldContent, fieldContent: object{fieldType: contentText, fieldText: piText(m.Content)}}}
		}
		if m.ToolName == piSubagentTool {
			if usage := piSubagentUsage(m.Details); usage != nil {
				setEntireMeta(u, "subagentUsage", usage)
			}
		}
		return []object{u}, nil
	}
	return nil, nil
}

func piBlocks(raw json.RawMessage) ([]piBlock, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var blocks []piBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, fmt.Errorf("decode Pi content: %w", err)
	}
	return blocks, nil
}

// piText is a tool result's text blocks joined; anything else as JSON.
func piText(raw json.RawMessage) string {
	blocks, err := piBlocks(raw)
	if err != nil {
		return string(raw)
	}
	var parts []string
	for _, b := range blocks {
		if b.Type == contentText {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// stamp tags updates with their entry; message chunks also start a new
// bubble per entry (messageId).
func stamp(updates []object, id string) {
	for _, u := range updates {
		setEntireMeta(u, "entryId", id)
		switch u[fieldSessionUpdate] {
		case "user_message_chunk", "agent_message_chunk", "agent_thought_chunk":
			u["messageId"] = id
		}
	}
}

// piPrompt is a user message's text (a subagent's "Task: …" prompt).
func piPrompt(raw json.RawMessage) (string, bool) {
	var m piMessage
	if json.Unmarshal(raw, &m) != nil || m.Role != roleUser {
		return "", false
	}
	var text string
	if json.Unmarshal(m.Content, &text) == nil {
		return text, true
	}
	return piText(m.Content), true
}

// moveTo applies a Branch event: the viewer now shows the branch ending at
// to ("" = before the first entry). It refuses an entry not read yet.
func (d *piDecoder) moveTo(to string) ([]object, bool) {
	if _, ok := d.parent[to]; to != "" && !ok {
		return nil, false
	}
	return d.move(to), true
}

// move shows the branch ending at to instead of the one ending at the
// current leaf: entries only on the old branch are dropped (one drop
// marker), and dropped entries on the new branch are sent again.
func (d *piDecoder) move(to string) []object {
	onNew := map[string]bool{}
	toPath := d.path(to)
	for _, id := range toPath {
		onNew[id] = true
	}
	var drop []string
	for _, id := range d.path(d.leaf) {
		if !onNew[id] && !d.dropped[id] && d.sent[id] != nil {
			shown := id // the entryId the viewer knows it by
			if id == d.earlyEntry {
				shown = piPromptID
			}
			drop = append(drop, shown)
			d.dropped[id] = true
		}
	}
	var out []object
	if len(drop) > 0 {
		out = append(out, infoEvent("drop", drop))
	}
	for _, id := range toPath {
		if d.dropped[id] {
			delete(d.dropped, id)
			out = append(out, d.sent[id]...)
		}
	}
	d.leaf = to
	return out
}

// path is the branch ending at id, root first. The walk stops at an
// unknown id and is bounded by the number of entries (no cycles).
func (d *piDecoder) path(id string) []string {
	var rev []string
	for range len(d.parent) + 1 {
		parent, ok := d.parent[id]
		if id == "" || !ok {
			break
		}
		rev = append(rev, id)
		id = parent
	}
	slices.Reverse(rev)
	return rev
}

// piSubagentTool names the tool that launches Pi subagents: only its calls
// are matched against children's prompts.
const piSubagentTool = "subagent"

// piSubagentUsage sums the usage of a subagent call's children (its
// details.results), in the token names the viewer reads (ACP's usage).
// Only the totals: details also holds every child's messages.
func piSubagentUsage(details json.RawMessage) object {
	var dt struct {
		Results []struct {
			Usage *struct {
				Input      int64 `json:"input"`
				Output     int64 `json:"output"`
				CacheRead  int64 `json:"cacheRead"`
				CacheWrite int64 `json:"cacheWrite"`
			} `json:"usage"`
		} `json:"results"`
	}
	if len(details) == 0 || json.Unmarshal(details, &dt) != nil {
		return nil
	}
	var in, out, read, write int64
	found := false
	for _, r := range dt.Results {
		if u := r.Usage; u != nil {
			in, out, read, write, found = in+u.Input, out+u.Output, read+u.CacheRead, write+u.CacheWrite, true
		}
	}
	if !found {
		return nil
	}
	return object{"inputTokens": in, "outputTokens": out, "cachedReadTokens": read, "cachedWriteTokens": write,
		"totalTokens": in + out + read + write}
}

func (d *piDecoder) openCall(id string, args json.RawMessage) {
	type step struct {
		Agent string `json:"agent"`
		Task  string `json:"task"`
	}
	var a struct {
		Agent string `json:"agent"`
		Task  string `json:"task"`
		Tasks []step `json:"tasks"`
		Chain []step `json:"chain"`
	}
	if json.Unmarshal(args, &a) != nil {
		return
	}
	c := &piCall{id: id}
	if a.Task != "" {
		c.tasks = append(c.tasks, piTask{agent: a.Agent, text: a.Task})
	}
	for _, s := range a.Tasks {
		c.tasks = append(c.tasks, piTask{agent: s.Agent, text: s.Task})
	}
	for _, s := range a.Chain {
		c.tasks = append(c.tasks, piTask{agent: s.Agent, text: s.Task, chain: true})
	}
	if len(c.tasks) > 0 {
		d.calls = append(d.calls, c)
	}
}

func (d *piDecoder) closeCall(id string, failed bool) {
	for i, c := range d.calls {
		if c.id == id {
			d.calls = slices.Delete(d.calls, i, i+1)
			d.closed = append(d.closed, piClosed{callID: id, failed: failed})
			return
		}
	}
}

// takeClosed returns the subagent calls closed since the last call.
func (d *piDecoder) takeClosed() []piClosed {
	out := d.closed
	d.closed = nil
	return out
}

// match finds the open subagent task a child was started with, from its
// first prompt ("Task: <task>"): in call order, each task at most once.
// The prompt format follows Pi 0.70.2's reference subagent extension.
func (d *piDecoder) match(prompt string) (callID, agent, task string, ok bool) {
	text := strings.TrimPrefix(prompt, "Task: ")
	for _, c := range d.calls {
		for i := range c.tasks {
			t := &c.tasks[i]
			if !t.used && t.matches(text) {
				t.used = true
				return c.id, t.agent, text, true
			}
		}
	}
	return "", "", "", false
}

// matches compares a task with a child's prompt. A chain step's {previous}
// is replaced by the previous step's output, so only the text around it
// must match.
func (t piTask) matches(text string) bool {
	before, after, found := strings.Cut(t.text, "{previous}")
	if !t.chain || !found {
		return t.text == text
	}
	return len(text) >= len(before)+len(after) && strings.HasPrefix(text, before) && strings.HasSuffix(text, after)
}
