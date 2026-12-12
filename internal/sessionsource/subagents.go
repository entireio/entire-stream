package sessionsource

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// kindSpawned is the event a parent's stream gets when one of its tool calls
// launched a subagent.
const kindSpawned = "subagent.spawned"

// SubagentNaming is what the agent layer knows about its subagents: how a
// child session is named, and how a launching tool call is described.
// sessionsource finds the launches itself, generically: a tool result that
// carries the child's agent ID (transcript.ToolResult.Agent).
type SubagentNaming struct {
	// ChildSessionID is the session ID of the child stream for the agent's
	// own child ID; "" skips the launch.
	ChildSessionID func(agentID string) string
	// Describe names a tool call and its task, from the tool_use block's
	// name and input. It is called once per tool call, when its block is
	// first seen, whether or not the call turns out to launch a subagent.
	Describe func(toolName string, input json.RawMessage) (name, task string)
	// OnePerChild sends one subagent.spawned per child, for the first tool
	// call whose result names it; later calls naming the same child (Codex
	// names it again in each interaction with it) send nothing, so its card
	// stays on the call that launched it. Unset, every call naming a child
	// sends one, and the server keeps the last: Claude's and OpenCode's
	// cards move to a resumed or reused child's later call.
	OnePerChild bool
}

// Bounds of the spawn state, which is per stream and rebuilt from line 1 by
// ResetTo.
const (
	// maxToolCalls caps the tool calls remembered by ID (their description,
	// or that their launch was emitted), and with OnePerChild the children
	// spawned. The oldest is forgotten first: a launching call's result
	// follows its call closely, so only a launch restated after more calls
	// than this, or a child named again after more children than this,
	// could be emitted again. The server keeps the last one per
	// childSessionId, so with OnePerChild that child's card then moves to
	// its last call, off the one that spawned it.
	maxToolCalls = 1024
	// maxSpawnText caps the name and task of a subagent.spawned body.
	maxSpawnText = 4 << 10
)

// spawnBody is subagent.spawned's body.
type spawnBody struct {
	ChildSessionID string `json:"childSessionId"`
	ToolCallID     string `json:"toolCallId"`
	Name           string `json:"name"`
	Task           string `json:"task"`
}

// toolCall is what is remembered of one tool call.
type toolCall struct {
	name, task string
	spawned    bool // its subagent.spawned was produced; name and task are dropped
}

// spawns finds subagent launches in a stream's records. Its state is a pure
// function of the records fed since line 1, so the events it produces are
// too.
type spawns struct {
	naming *SubagentNaming
	calls  map[string]*toolCall // by tool_use ID
	order  []string             // keys of calls, oldest first
	// children are the child session IDs spawned, with OnePerChild; nil
	// without.
	children   map[string]bool
	childOrder []string // keys of children, oldest first
	// last is the last tool_use block of the message lastMsg, which a
	// result without a ToolUseID targets.
	lastMsg, last string
}

func newSpawns(naming *SubagentNaming) *spawns {
	if naming == nil || naming.ChildSessionID == nil {
		return nil
	}
	p := &spawns{naming: naming, calls: make(map[string]*toolCall)}
	if naming.OnePerChild {
		p.children = make(map[string]bool)
	}
	return p
}

// toolUseBlock is the part of a compact tool_use block spawns and edits
// read.
type toolUseBlock struct {
	Type   string          `json:"type"`
	ID     string          `json:"id"`
	Name   string          `json:"name"`
	Input  json.RawMessage `json:"input"`
	Result *struct {
		Agent  *transcript.ToolResultAgent `json:"agent"`
		Status string                      `json:"status"`
	} `json:"result"`
}

var toolUseMarker = []byte(`"` + transcript.ContentTypeToolUse + `"`)

// feed returns the bodies of the subagent.spawned events records imply, in
// record order: one per tool call whose result names an agent, the first
// time it does.
func (p *spawns) feed(records []transcript.Record) []json.RawMessage {
	if p == nil {
		return nil
	}
	var bodies []json.RawMessage
	for _, r := range records {
		// Only these ops carry tool calls or their results.
		//exhaustive:ignore
		switch r.Op {
		case transcript.OpMessage, transcript.OpAppend:
			bodies = p.content(bodies, r)
		case transcript.OpResult:
			bodies = p.result(bodies, r)
		}
	}
	return bodies
}

// content reads the tool_use blocks of a message or append record: each new
// call is described, and a result inlined in the block may name an agent.
func (p *spawns) content(bodies []json.RawMessage, r transcript.Record) []json.RawMessage {
	if r.Op == transcript.OpMessage && r.ID == p.lastMsg {
		p.last = "" // the message's content is replaced
	}
	var blocks []json.RawMessage
	if !bytes.Contains(r.Content, toolUseMarker) || json.Unmarshal(r.Content, &blocks) != nil {
		return bodies
	}
	for _, raw := range blocks {
		var b toolUseBlock
		if json.Unmarshal(raw, &b) != nil || b.Type != transcript.ContentTypeToolUse || b.ID == "" {
			continue
		}
		p.lastMsg, p.last = r.ID, b.ID
		p.describe(b.ID, b.Name, b.Input)
		if b.Result != nil && b.Result.Agent != nil {
			bodies = p.spawn(bodies, b.ID, b.Result.Agent.ID)
		}
	}
	return bodies
}

// result reads a result record, which may name an agent. Without a
// ToolUseID it targets the message's last tool_use block.
func (p *spawns) result(bodies []json.RawMessage, r transcript.Record) []json.RawMessage {
	if r.Result == nil || r.Result.Agent == nil {
		return bodies
	}
	id := r.ToolUseID
	if id == "" && r.ID == p.lastMsg {
		id = p.last
	}
	if id == "" {
		return bodies // no tool call to link the child to
	}
	return p.spawn(bodies, id, r.Result.Agent.ID)
}

// describe remembers tool call id, the first time it is seen.
func (p *spawns) describe(id, toolName string, input json.RawMessage) {
	if p.calls[id] != nil {
		return
	}
	name, task := toolName, ""
	if p.naming.Describe != nil {
		name, task = p.naming.Describe(toolName, input)
	}
	p.remember(id, &toolCall{name: capText(name), task: capText(task)})
}

// spawn appends the subagent.spawned body for tool call id launching
// agentID, unless it was produced already, for this call or, with
// OnePerChild, for this child.
func (p *spawns) spawn(bodies []json.RawMessage, id, agentID string) []json.RawMessage {
	if agentID == "" {
		return bodies
	}
	c := p.calls[id]
	if c == nil {
		// The result came before its call; it shouldn't.
		c = &toolCall{}
		p.remember(id, c)
	}
	if c.spawned {
		return bodies
	}
	child := p.naming.ChildSessionID(agentID)
	if child == "" || p.children[child] {
		return bodies
	}
	p.rememberChild(child)
	// Plain strings: the encoding never fails.
	body := mustMarshal(spawnBody{ChildSessionID: child, ToolCallID: id, Name: c.name, Task: c.task}, nil)
	c.spawned, c.name, c.task = true, "", ""
	return append(bodies, body)
}

func (p *spawns) remember(id string, c *toolCall) {
	if len(p.order) >= maxToolCalls {
		delete(p.calls, p.order[0])
		p.order = p.order[1:]
	}
	p.calls[id] = c
	p.order = append(p.order, id)
}

// rememberChild remembers child as spawned, with OnePerChild.
func (p *spawns) rememberChild(child string) {
	if p.children == nil {
		return
	}
	if len(p.childOrder) >= maxToolCalls {
		delete(p.children, p.childOrder[0])
		p.childOrder = p.childOrder[1:]
	}
	p.children[child] = true
	p.childOrder = append(p.childOrder, child)
}

// capText cuts s to maxSpawnText bytes on a rune boundary, with the marker.
func capText(s string) string { return cutTo(s, maxSpawnText) }

// spawnEvents returns the subagent.spawned events of bodies, at their
// line's ts; nil without bodies.
func spawnEvents(bodies []json.RawMessage, ts time.Time) []livestream.Event {
	var events []livestream.Event
	for _, b := range bodies {
		events = append(events, livestream.Event{Kind: kindSpawned, TS: ts, Body: b})
	}
	return events
}
