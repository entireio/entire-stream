package main

import (
	"strconv"
	"strings"
	"time"
)

// step is one scripted event and when it is due, as an offset from the
// run's start.
type step struct {
	at   time.Duration
	kind string
	turn int // 0 = no turn
	ts   time.Time
	body map[string]any
}

// pending is an event before session stamps it.
type pending struct {
	kind string
	body map[string]any
}

func ev(kind string, body map[string]any) pending { return pending{kind: kind, body: body} }

const (
	kindOpen      = "session.open"
	kindRecords   = "records"
	kindClose     = "session.close"
	reasonEnded   = "ended"
	roleUser      = "user"
	roleAssistant = "assistant"
	fakeAgent     = "Claude Code"
	// fakeModel is the model a session starts on; a script can switch it, as
	// /model does.
	fakeModel = "claude-opus-5-5"
	// beat paces the scripts like an agent writing its transcript; --speed scales it.
	beat = 250 * time.Millisecond
	// wordsPerChunk is how many words each streamed piece of a reply carries.
	wordsPerChunk = 3
	// toolTokens is the output tokens of a tool call's input.
	toolTokens = 40
	// tsLayout is RFC 3339 with milliseconds.
	tsLayout = "2006-01-02T15:04:05.000Z07:00"
)

// session writes one scripted session down as a timeline of steps; nothing is
// sent while a script runs. A subagent's session is written on its own
// timeline, starting where its parent spawned it.
type session struct {
	id      string
	parent  string // set for a subagent's session
	cwd     string // cwd in session.open
	version string // cliVersion in session.open
	model   string // the model of the assistant messages written next
	start   time.Time
	speed   float64 // pacing multiplier; 0 means 1
	at      time.Duration
	steps   []step
	// outTokens is each assistant message's output tokens so far.
	outTokens map[string]int
	// all collects every session of the run, the root first.
	all *[]*session
}

// scenario is a scripted session, after its session.open.
type scenario func(s *session)

var scenarios = map[string]scenario{
	"basic": basicScenario,
	"tools": toolsScenario,
	"long":  longScenario,
	"drop":  dropScenario,
}

// write writes the session id and the subagents it spawns, root first. As
// with Claude, whose subagents' own ends are never seen, the subagents'
// sessions close with the root's.
func write(id, cwd, version string, start time.Time, speed float64, script scenario) []*session {
	var all []*session
	s := &session{id: id, cwd: cwd, version: version, model: fakeModel, start: start, speed: speed, all: &all}
	all = append(all, s)
	play(s, script)
	for _, c := range all[1:] {
		c.at = max(c.at, s.at)
		c.emit(0, ev(kindClose, closeBody(reasonEnded)))
	}
	return all
}

// play writes session.open, then the script. Its body is what sessionsource
// sends: no model, which changes within a session; the model is on each
// assistant message's usage instead.
func play(s *session, script scenario) {
	open := map[string]any{"agent": fakeAgent, "cliVersion": s.version, "cwd": s.cwd}
	if s.parent != "" {
		open["parentSessionId"] = s.parent
	}
	s.emit(0, ev(kindOpen, open))
	script(s)
}

func (s *session) now() time.Time { return s.start.Add(s.at) }

func (s *session) ts() string { return s.now().UTC().Format(tsLayout) }

// emit adds evs, due now; turn 0 means no turn.
func (s *session) emit(turn int, evs ...pending) {
	for _, e := range evs {
		s.steps = append(s.steps, step{at: s.at, kind: e.kind, turn: turn, ts: s.now(), body: e.body})
	}
}

func (s *session) pause(d time.Duration) {
	if s.speed > 0 {
		d = time.Duration(float64(d) / s.speed)
	}
	s.at += d
}

func (s *session) records(turn int, recs ...map[string]any) {
	s.emit(turn, ev(kindRecords, recordsBody(recs...)))
}

// prompt starts a turn with the user's prompt.
func (s *session) prompt(turn int, text string) {
	s.pause(beat)
	s.emit(turn,
		ev("turn.start", map[string]any{"by": "local"}),
		ev(kindRecords, recordsBody(message("u"+strconv.Itoa(turn), roleUser, s.ts(), textBlock(text)))),
	)
}

// reply streams an assistant message the way a transcript grows: a message
// record with the first few words, then an append per further few words, each
// with the call's usage so far.
func (s *session) reply(turn int, id, text string) {
	chunks := chunk(text)
	s.pause(beat)
	m := message(id, roleAssistant, s.ts(), textBlock(chunks[0]))
	m["usage"] = s.usage(turn, id, tokens(chunks[0]))
	s.records(turn, m)
	for _, c := range chunks[1:] {
		s.pause(beat / 2)
		s.records(turn, s.appendAssistant(turn, id, tokens(c), textBlock(c)))
	}
}

// usage adds out to assistant message id's output tokens and returns its
// per-call snapshot, as the CLI's Claude adapter puts it on the message's
// records: the model with the call's token counts. The context, and so the
// input tokens, grows with the turn.
func (s *session) usage(turn int, id string, out int) map[string]any {
	if s.outTokens == nil {
		s.outTokens = map[string]int{}
	}
	s.outTokens[id] += out
	return map[string]any{"model": s.model, "inputTokens": 800 + 400*turn, "outputTokens": s.outTokens[id]}
}

// appendAssistant appends blocks to assistant message id with its usage after
// out more output tokens.
func (s *session) appendAssistant(turn int, id string, out int, blocks ...map[string]any) map[string]any {
	a := appendBlocks(id, s.ts(), blocks...)
	a["usage"] = s.usage(turn, id, out)
	return a
}

// tokens is a rough output token count for text.
func tokens(text string) int { return len(strings.Fields(text)) * 4 / 3 }

// chunk splits text into pieces of wordsPerChunk words that concatenate back
// to text.
func chunk(text string) []string {
	words := strings.SplitAfter(text, " ")
	var out []string
	for i := 0; i < len(words); i += wordsPerChunk {
		out = append(out, strings.Join(words[i:min(i+wordsPerChunk, len(words))], ""))
	}
	return out
}

// tool appends a tool call to message msgID, then its result.
func (s *session) tool(turn int, msgID, toolID, name string, input map[string]any, output string) {
	s.pause(beat)
	s.records(turn, s.appendAssistant(turn, msgID, toolTokens, toolUse(toolID, name, input)))
	s.pause(beat)
	s.records(turn, result(msgID, toolID, output))
}

func (s *session) endTurn(turn int) {
	s.emit(turn, ev("turn.end", map[string]any{"stopReason": "end_turn"}))
}

// end ends the last turn and closes the session, session.close last as
// entire-api requires.
func (s *session) end(turn int) {
	s.pause(beat)
	s.emit(turn,
		ev("turn.end", map[string]any{"stopReason": "end_turn"}),
		ev(kindClose, closeBody(reasonEnded)),
	)
}

// agent runs a subagent the way Claude's Agent tool does: the call is
// appended to message msgID, the subagent's session (<id>:agent:<agentID>)
// opens on the parent's model and runs its script while the parent waits, then the call's result
// names the agent, and subagent.spawned follows that records event at its ts.
// Its name and task are what sessionsource sends for Claude: subagent_type
// and description.
func (s *session) agent(turn int, msgID, toolID, agentID string, input map[string]any, output string, script scenario) {
	s.pause(beat)
	s.records(turn, s.appendAssistant(turn, msgID, toolTokens, toolUse(toolID, "Agent", input)))
	c := &session{
		id: s.id + ":agent:" + agentID, parent: s.id, cwd: s.cwd, version: s.version, model: s.model,
		start: s.start, speed: s.speed, at: s.at, all: s.all,
	}
	*s.all = append(*s.all, c)
	play(c, script)
	s.at = c.at
	s.pause(beat)
	out := outcome(output)
	out["agent"] = map[string]any{"id": agentID}
	s.emit(turn,
		ev(kindRecords, recordsBody(resultRecord(msgID, toolID, out))),
		ev("subagent.spawned", map[string]any{
			"childSessionId": c.id, "toolCallId": toolID, "name": input["subagent_type"], "task": input["description"],
		}),
	)
}

// Transcript records (the entire CLI's transcript/README.md, "Record wire
// format v1"). Every message and append carries ts: an append without one
// clears the message's timestamp.

func textBlock(text string) map[string]any { return map[string]any{"type": "text", "text": text} }

func toolUse(id, name string, input map[string]any) map[string]any {
	return map[string]any{"type": "tool_use", "id": id, "name": name, "input": input}
}

func message(id, role, ts string, blocks ...map[string]any) map[string]any {
	return map[string]any{"op": "message", "id": id, "role": role, "ts": ts, "content": blocks}
}

func appendBlocks(id, ts string, blocks ...map[string]any) map[string]any {
	return map[string]any{"op": "append", "id": id, "ts": ts, "content": blocks}
}

func result(id, toolUseID, output string) map[string]any {
	return resultRecord(id, toolUseID, outcome(output))
}

func resultRecord(id, toolUseID string, outcome map[string]any) map[string]any {
	return map[string]any{"op": "result", "id": id, "toolUseId": toolUseID, "result": outcome}
}

// outcome is a successful tool call's result.
func outcome(output string) map[string]any {
	return map[string]any{"output": output, "status": "success"}
}

func recordsBody(recs ...map[string]any) map[string]any {
	return map[string]any{"records": recs}
}

func closeBody(reason string) map[string]any { return map[string]any{"reason": reason} }

// usageRecord replaces message id's usage snapshot.
func usageRecord(id string, usage map[string]any) map[string]any {
	return map[string]any{"op": "usage", "id": id, "usage": usage}
}

// bash is a Bash tool call's input.
func bash(command string) map[string]any { return map[string]any{"command": command} }

func drop(id string) map[string]any { return map[string]any{"op": "drop", "id": id} }

func basicScenario(s *session) {
	s.prompt(1, "What's in this repo?")
	s.reply(1, "a1", "Let me look at the files in the repository root to see how the project is laid out.")
	s.tool(1, "a1", "toolu_1", "Bash", bash("ls"), "README.md\ngo.mod\ncmd/\n")
	s.records(1, usageRecord("a1", s.usage(1, "a1", 12)))
	s.reply(1, "a2", "It's a Go module with a README at the top level. The commands live under cmd/, one directory per binary, and go.mod pins the module path and Go version.")
	s.endTurn(1)
	s.prompt(2, "Thanks. Anything else?")
	s.reply(2, "a3", "That's all there is at the top level for now. Ask me about any of the commands and I'll dig in.")
	s.end(2)
}

func toolsScenario(s *session) {
	s.prompt(1, "Fix the failing test.")
	s.reply(1, "a1", "I'll run the tests first to see which one fails and why.")
	s.tool(1, "a1", "toolu_1", "Bash", bash("go test ./..."), "--- FAIL: TestAdd\nFAIL\n")
	s.tool(1, "a1", "toolu_2", "Read", map[string]any{"file_path": "add.go"}, "func Add(a, b int) int { return a - b }\n")
	s.agent(1, "a1", "toolu_agent", "a7c1d2e3f4a5b6c70",
		map[string]any{"subagent_type": "Explore", "description": "Find callers", "prompt": "Find the callers of Add"},
		"Add is called only from main.go.",
		func(c *session) {
			c.model = "claude-haiku-5-5" // Explore's model
			c.prompt(1, "Find the callers of Add")
			c.reply(1, "c1", "I searched the module for calls to Add. It is called only from main.go, where it sums two flags.")
			c.endTurn(1)
		})
	s.tool(1, "a1", "toolu_3", "Edit",
		map[string]any{"file_path": "add.go", "old_string": "a - b", "new_string": "a + b"},
		"The file add.go has been updated.")
	s.tool(1, "a1", "toolu_4", "Bash", bash("go test ./..."), "ok\n")
	s.reply(1, "a2", "Fixed: Add subtracted its arguments instead of adding them. I changed the minus to a plus, and the whole suite passes again.")
	s.end(1)
}

// longScenario runs many turns, to stress updates in place, and switches the
// model halfway, as /model does.
func longScenario(s *session) {
	const turns = 25
	for t := 1; t <= turns; t++ {
		n := strconv.Itoa(t)
		if t == turns/2+1 {
			s.model = "claude-sonnet-5-5"
		}
		s.prompt(t, "Step "+n+": keep going.")
		s.reply(t, "a"+n, "Working on step "+n+". I'm reading the code first, then making the change and checking it.")
		s.tool(t, "a"+n, "toolu_"+n, "Bash", bash("echo "+n), n+"\n")
		if t < turns {
			s.endTurn(t)
		}
	}
	s.end(turns)
}

// dropScenario removes a message, as a Pi branch move does.
func dropScenario(s *session) {
	s.prompt(1, "Try one approach, then another.")
	s.reply(1, "a1", "First approach: rewrite the whole module from scratch, starting with the parser.")
	s.pause(2 * beat)
	s.records(1, drop("a1"))
	s.reply(1, "a2", "Second approach: change one line in the parser and leave the rest alone.")
	s.end(1)
}
