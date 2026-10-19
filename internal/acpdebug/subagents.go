package acpdebug

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Subagent recognition: which tool calls launch a subagent, and which calls
// belong to one, read from each agent's own ACP shapes. Pure functions: the
// tracker owns the task records (tasks.go).

// claudeCode is the Claude adapter's _meta.claudeCode on a tool call.
type claudeCode struct {
	ToolName        string          `json:"toolName"`
	ParentToolUseID string          `json:"parentToolUseId"`
	ToolResponse    json.RawMessage `json:"toolResponse"`
}

// decode unmarshals raw into v, keeping what it could decode when only some
// field has an unexpected type (json fills the rest). It reports false for
// anything else (empty or malformed JSON).
func decode(raw json.RawMessage, v any) bool {
	err := json.Unmarshal(raw, v)
	var te *json.UnmarshalTypeError
	return err == nil || errors.As(err, &te)
}

// isObject reports whether raw is a JSON object.
func isObject(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) > 0 && t[0] == '{'
}

func claudeCodeOf(u update) claudeCode {
	var cc claudeCode
	if raw := u.Meta["claudeCode"]; len(raw) > 0 && !decode(raw, &cc) {
		return claudeCode{}
	}
	return cc
}

// delegation is the input fields agents use for a subagent launch.
type delegation struct {
	SubagentType  json.RawMessage `json:"subagent_type"` // Claude, OpenCode
	SubagentType2 json.RawMessage `json:"subagentType"`  // Cursor: {"unspecified":{}}
	AgentType     string          `json:"agent_type"`    // Copilot
	Mode          string          `json:"mode"`          // Copilot: sync or background
	Name          string          `json:"name"`          // Copilot
	Description   string          `json:"description"`
	Prompt        string          `json:"prompt"`
	ToolName      string          `json:"_toolName"` // Cursor
	Agent         string          `json:"agent"`     // Pi, one task
	Task          string          `json:"task"`      // Pi, one task
}

func delegationOf(u update) delegation {
	var d delegation
	if !isObject(u.RawInput) || !decode(u.RawInput, &d) {
		return delegation{}
	}
	if isPiSubagent(u) {
		piDelegation(&d, u.RawInput)
	}
	return d
}

// piDelegation reads Pi's subagent input: one task names its agent and
// prompt; parallel tasks or a chain name their distinct agents, described
// by their mode and size.
func piDelegation(d *delegation, raw json.RawMessage) {
	if d.Agent != "" && d.Task != "" {
		d.AgentType, d.Prompt = d.Agent, d.Task
		return
	}
	type step struct {
		Agent string `json:"agent"`
	}
	var in struct {
		Tasks []step `json:"tasks"`
		Chain []step `json:"chain"`
	}
	if !decode(raw, &in) {
		return
	}
	steps, desc := in.Tasks, fmt.Sprintf("parallel: %d tasks", len(in.Tasks))
	if len(steps) == 0 {
		steps, desc = in.Chain, fmt.Sprintf("chain: %d steps", len(in.Chain))
	}
	if len(steps) == 0 {
		return
	}
	var agents []string
	for _, s := range steps {
		if s.Agent != "" && !slices.Contains(agents, s.Agent) {
			agents = append(agents, s.Agent)
		}
	}
	d.AgentType = strings.Join(agents, ", ")
	if d.Description == "" {
		d.Description = desc
	}
}

// isCopilot reports Copilot's launch input: agent_type and prompt, with a
// mode or name (an MCP tool may take an agent_type argument too).
func (d delegation) isCopilot() bool {
	return d.AgentType != "" && d.Prompt != "" && (d.Mode != "" || d.Name != "")
}

// typeName reads a subagent type given as a string, or as an object whose
// single (first, sorted) key names it (Cursor's {"unspecified":{}}).
func typeName(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil || len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys[0]
}

func (d delegation) typ() string {
	if t := typeName(d.SubagentType); t != "" {
		return t
	}
	if t := typeName(d.SubagentType2); t != "" {
		return t
	}
	return d.AgentType
}

// Recognizer names (task.agent), and the update kinds and content type the
// recognizers read.
const (
	agentClaude   = "claude"
	agentNamed    = "named"
	agentAir      = "air"
	agentOpenCode = "opencode"
	agentCursor   = "cursor"
	agentCopilot  = "copilot"
	agentCodex    = "codex"
	agentGuess    = "guess"

	updToolCall       = "tool_call"
	updToolCallUpdate = "tool_call_update"
	contentText       = "text"
	// Tool call statuses (named call*: relay_fix_test.go already has
	// toolCompleted/toolPending message constants).
	callPending   = "pending"
	callCompleted = "completed"
	callFailed    = "failed"
)

// isAgentTool reports whether name is Claude's subagent tool (Agent, or Task
// in older Claude Code).
func isAgentTool(name string) bool { return name == "Agent" || name == "Task" }

// isLaunch reports whether u is (part of) a tool call that launches a
// subagent, and which recognizer matched. Stateless: the log label uses it.
func isLaunch(u update) (agent string, ok bool) {
	if u.Kind != updToolCall && u.Kind != updToolCallUpdate {
		return "", false
	}
	cc := claudeCodeOf(u)
	switch {
	case isAgentTool(cc.ToolName):
		return agentClaude, true
	case isAgentTool(u.Name):
		return agentNamed, true
	case u.air().Subagent:
		return agentAir, true
	case u.Title == "task" && u.ToolKind == "think":
		return agentOpenCode, true
	case codexOf(u).isSpawn(u.Title):
		return agentCodex, true
	case isPiSubagent(u):
		return agentNamed, true
	}
	d := delegationOf(u)
	switch {
	case isAgentTool(u.Title) && d.typ() != "":
		// A client titling the call with Claude's tool name (the entire
		// stream observer does), with a subagent type in its input.
		return agentNamed, true
	case u.ToolKind == "think" && d.Prompt != "" && typeName(d.SubagentType) != "":
		// OpenCode's later updates: titled by the description, with the input.
		return agentOpenCode, true
	case d.ToolName == "task":
		return agentCursor, true
	case d.isCopilot() && len(u.Meta["claudeCode"]) == 0:
		return agentCopilot, true
	case d.Prompt != "" && (typeName(d.SubagentType) != "" || typeName(d.SubagentType2) != ""):
		return agentGuess, true
	}
	return "", false
}

// isPiSubagent reports Pi's subagent tool call as the entire stream observer
// sends it: titled with the tool name, kind other, its input naming one
// task, parallel tasks or a chain.
func isPiSubagent(u update) bool {
	if u.Title != "subagent" || u.ToolKind != "other" || !isObject(u.RawInput) {
		return false
	}
	var in struct {
		Agent string          `json:"agent"`
		Task  string          `json:"task"`
		Tasks json.RawMessage `json:"tasks"`
		Chain json.RawMessage `json:"chain"`
	}
	return decode(u.RawInput, &in) && ((in.Agent != "" && in.Task != "") || len(in.Tasks) > 0 || len(in.Chain) > 0)
}

// taskFields is what one update tells about a task (zero fields: unknown).
type taskFields struct {
	ToolCallID  string
	Agent       string
	Type        string
	Description string
	Prompt      string
	Model       string
	ChildID     string
	ChildHint   string // names a child session the client streams itself: linked, never created
	Background  bool   // launched to run on after its call returns
	ChildState  string // the agent's own report of the subagent's state (Codex)
	DurationMs  *int64
	ToolUses    *int64
	Tokens      *tokenUsage
	Result      string
}

// recognition is what recognize found in one update.
type recognition struct {
	Task         *taskFields   // fields for the task with Task.ToolCallID (new or known)
	Belongs      string        // this call belongs to the task launched by this toolCallId
	Unattributed int           // a Copilot subagent call with this many Copilot tasks open
	Warn         string        // log once: e.g. a conflicting Copilot subagent id
	Reports      []*taskFields // what a call tells about other, known tasks (Codex)
}

// recognize inspects one tool_call/tool_call_update against the session's
// tasks (all, by launching toolCallId: late fields can arrive after a task
// ended) and openCopilot (Copilot tasks neither finished nor abandoned,
// oldest first). It never fails: unknown or partial shapes find nothing.
func recognize(u update, tasks map[string]*task, openCopilot []*task) recognition {
	var r recognition
	if (u.Kind != updToolCall && u.Kind != updToolCallUpdate) || u.ToolCallID == "" {
		return r
	}
	cc := claudeCodeOf(u)
	// A call made inside a subagent.
	if p := cc.ParentToolUseID; p != "" && p != u.ToolCallID {
		r.Belongs = p
		return r
	}
	// A Copilot subagent's call (never one of the tasks themselves).
	if id := copilotAgentID(u); id != "" && tasks[u.ToolCallID] == nil {
		switch len(openCopilot) {
		case 0:
		case 1:
			tk := openCopilot[0]
			r.Belongs = tk.ToolCallID
			switch tk.ChildID {
			case "":
				r.Task = &taskFields{ToolCallID: tk.ToolCallID, ChildID: id}
			case id:
			default:
				r.Warn = fmt.Sprintf("Copilot subagent %s also reported as %s; keeping %s", tk.ToolCallID, id, tk.ChildID)
			}
		default:
			r.Unattributed = len(openCopilot)
		}
		return r
	}
	// A Codex call reporting on subagents it launched earlier.
	if known := tasks[u.ToolCallID]; known == nil {
		r.Reports = codexReports(u, tasks)
	}
	// The launching call: new, or a task we already know.
	agent, launch := isLaunch(u)
	known := tasks[u.ToolCallID]
	if known == nil && !launch {
		return r
	}
	f := &taskFields{ToolCallID: u.ToolCallID, Agent: agent}
	if known != nil {
		f.Agent = known.Agent
	}
	d := delegationOf(u)
	f.Type, f.Description, f.Prompt = d.typ(), d.Description, d.Prompt
	claudeResponse(f, cc.ToolResponse)
	if f.Agent == agentNamed && f.ChildID != "" {
		// A relaying client's agentId names the subagent, not a session.
		f.ChildHint, f.ChildID = f.ChildID, ""
	}
	agentResultText(f, u)
	codexSpawnFields(f, u)
	openCodeOutput(f, u.RawOutput)
	cursorOutput(f, u.RawOutput)
	piUsage(f, u)
	// Only a finished call's output is the subagent's result: while it
	// runs, Claude's content echoes the prompt.
	if u.Status == callCompleted || u.Status == callFailed {
		f.Result = resultPreview(u)
	}
	r.Task = f
	return r
}

// copilotAgentID is Copilot's _meta["github.com/copilot"].agentId, set on
// calls a Copilot subagent makes.
func copilotAgentID(u update) string {
	var m struct {
		AgentID string `json:"agentId"`
	}
	if raw := u.Meta["github.com/copilot"]; len(raw) > 0 && decode(raw, &m) {
		return m.AgentID
	}
	return ""
}

// claudeResponse reads the Agent tool's _meta.claudeCode.toolResponse
// (arrives with or just before completion).
func claudeResponse(f *taskFields, raw json.RawMessage) {
	if !isObject(raw) {
		return
	}
	var r struct {
		AgentID           string `json:"agentId"`
		AgentType         string `json:"agentType"`
		Status            string `json:"status"`
		ResolvedModel     string `json:"resolvedModel"`
		TotalDurationMs   *int64 `json:"totalDurationMs"`
		TotalTokens       *int64 `json:"totalTokens"`
		TotalToolUseCount *int64 `json:"totalToolUseCount"`
		Usage             *struct {
			Input      int64 `json:"input_tokens"`
			Output     int64 `json:"output_tokens"`
			CacheRead  int64 `json:"cache_read_input_tokens"`
			CacheWrite int64 `json:"cache_creation_input_tokens"`
			Details    struct {
				Thinking int64 `json:"thinking_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if !decode(raw, &r) {
		return
	}
	f.ChildID = r.AgentID
	f.Background = r.Status == claudeAsyncLaunched
	if f.Type == "" {
		f.Type = r.AgentType
	}
	f.Model = r.ResolvedModel
	f.DurationMs, f.ToolUses = r.TotalDurationMs, r.TotalToolUseCount
	if r.Usage == nil && r.TotalTokens == nil {
		return
	}
	var t tokenUsage
	if r.Usage != nil {
		t = tokenUsage{Input: r.Usage.Input, Output: r.Usage.Output, CachedRead: r.Usage.CacheRead,
			CachedWrite: r.Usage.CacheWrite, Thought: r.Usage.Details.Thinking}
	}
	if r.TotalTokens != nil {
		t.Total = *r.TotalTokens
	}
	f.Tokens = &t
}

// claudeAsyncLaunched is the Agent tool's status for a background launch.
const claudeAsyncLaunched = "async_launched"

var (
	agentIDLine = regexp.MustCompile(`(?m)^agentId: ([A-Za-z0-9_-]+)`)
	usageBlock  = regexp.MustCompile(`(?s)<usage>(.*?)</usage>`)
	usageField  = regexp.MustCompile(`(?m)^(subagent_tokens|total_tokens|tool_uses|duration_ms): (\d+)`)
)

// agentResultText reads what Claude's Agent tool appends to its result
// text, all a client relaying only the text (the entire stream observer)
// passes on: "agentId: <id> (…)" and, once it finished,
// "<usage>subagent_tokens: N\ntool_uses: N\nduration_ms: N</usage>". The
// id names the subagent, not a session: it is a hint matched against the
// child sessions the client announces (subagent_spawned).
func agentResultText(f *taskFields, u update) {
	if f.Agent != agentNamed || (u.Status != callCompleted && u.Status != callFailed) {
		return
	}
	// The trailer comes last: the subagent's own report before it may
	// quote such lines.
	// The agent's own record (toolResponse) wins over the text.
	text := outputText(u.RawOutput)
	if ids := agentIDLine.FindAllStringSubmatch(text, -1); ids != nil && f.ChildHint == "" {
		f.ChildHint = ids[len(ids)-1][1]
	}
	f.Background = f.Background || strings.HasPrefix(text, "Async agent launched")
	blocks := usageBlock.FindAllStringSubmatch(text, -1)
	if blocks == nil {
		return
	}
	for _, kv := range usageField.FindAllStringSubmatch(blocks[len(blocks)-1][1], -1) {
		n, err := strconv.ParseInt(kv[2], 10, 64)
		if err != nil {
			continue
		}
		switch {
		case (kv[1] == "subagent_tokens" || kv[1] == "total_tokens") && f.Tokens == nil:
			f.Tokens = &tokenUsage{Total: n}
		case kv[1] == "tool_uses" && f.ToolUses == nil:
			f.ToolUses = &n
		case kv[1] == "duration_ms" && f.DurationMs == nil:
			f.DurationMs = &n
		}
	}
}

// outputText is a tool output's text: a JSON string, or its text blocks
// joined by newlines.
func outputText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if !decode(raw, &blocks) {
		return ""
	}
	var parts []string
	for _, b := range blocks {
		if b.Type == contentText {
			parts = append(parts, b.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// codexItem is the entire stream Codex observer's rawInput for a subagent
// item: a v1 collab call ("collab <tool>") or a v2 subagent activity
// ("spawn_agent <path>", "subagent <kind> <path>").
type codexItem struct {
	Tool              string   `json:"tool"`
	SenderThreadID    string   `json:"senderThreadId"`
	ReceiverThreadIDs []string `json:"receiverThreadIds"`
	Prompt            string   `json:"prompt"`
	Model             string   `json:"model"`
	AgentThreadID     string   `json:"agentThreadId"`
	AgentPath         string   `json:"agentPath"`
}

func codexOf(u update) codexItem {
	var c codexItem
	if isObject(u.RawInput) {
		decode(u.RawInput, &c)
	}
	return c
}

// isSpawn reports whether the item launches a subagent: a v1 spawnAgent
// collab call, or a v2 "spawn_agent" activity naming the child thread.
func (c codexItem) isSpawn(title string) bool {
	return (c.Tool == "spawnAgent" && c.SenderThreadID != "") ||
		(strings.HasPrefix(title, "spawn_agent ") && c.AgentThreadID != "")
}

// codexStates is a collab call's rawOutput.agentsStates: per child thread,
// its status and (once finished) its final message.
func codexStates(raw json.RawMessage) map[string]struct {
	Status  string `json:"status"`
	Message string `json:"message"`
} {
	var o struct {
		AgentsStates map[string]struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"agentsStates"`
	}
	if !isObject(raw) || !decode(raw, &o) {
		return nil
	}
	return o.AgentsStates
}

// codexSpawnFields reads a Codex spawn: its prompt (v1 only), model, path
// and child thread. The thread is the child session id Codex's observer
// announces; a live v1 call names it only in its completion's agentsStates.
// A spawn returns at once: the subagent runs on in the background.
func codexSpawnFields(f *taskFields, u update) {
	if f.Agent != agentCodex {
		return
	}
	f.Background = true
	c := codexOf(u)
	f.Prompt, f.Model, f.Description = c.Prompt, c.Model, c.AgentPath
	switch {
	case c.AgentThreadID != "":
		f.ChildHint = c.AgentThreadID
	case len(c.ReceiverThreadIDs) == 1:
		f.ChildHint = c.ReceiverThreadIDs[0]
	default:
		if st := codexStates(u.RawOutput); len(st) == 1 {
			for id := range st {
				f.ChildHint = id
			}
		}
	}
}

const codexInterrupted = "interrupted"

// codexFinal maps Codex's final CollabAgentStatus values to the state
// shown (pendingInit and running are not final).
var codexFinal = map[string]string{
	callCompleted: callCompleted, "errored": callFailed, codexInterrupted: codexInterrupted,
	"shutdown": "shutdown", "notFound": "not found",
}

// codexReports reads what a Codex call says about subagents launched
// earlier: a v2 "subagent completed …" activity, or a collab call's
// agentsStates (a v1 wait carries each child's final message).
func codexReports(u update, tasks map[string]*task) []*taskFields {
	byThread := func(id string) *task {
		for _, tk := range tasks {
			if tk.Agent == agentCodex && id != "" && (tk.hint == id || tk.ChildID == id) {
				return tk
			}
		}
		return nil
	}
	var out []*taskFields
	for _, kind := range []string{callCompleted, codexInterrupted} {
		if !strings.HasPrefix(u.Title, "subagent "+kind+" ") {
			continue
		}
		if tk := byThread(codexOf(u).AgentThreadID); tk != nil {
			out = append(out, &taskFields{ToolCallID: tk.ToolCallID, ChildState: kind})
		}
		return out
	}
	states := codexStates(u.RawOutput)
	ids := make([]string, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		st := states[id]
		state, final := codexFinal[st.Status]
		tk := byThread(id)
		if tk == nil || tk.ToolCallID == u.ToolCallID || !final {
			continue
		}
		f := &taskFields{ToolCallID: tk.ToolCallID, ChildState: state}
		if strings.TrimSpace(st.Message) != "" {
			f.Result = preview(st.Message)
		}
		out = append(out, f)
	}
	return out
}

// openCodeOutput reads OpenCode's task result: the child session and model.
func openCodeOutput(f *taskFields, raw json.RawMessage) {
	if f.Agent != agentOpenCode || !isObject(raw) {
		return
	}
	var o struct {
		Metadata struct {
			SessionID       string `json:"sessionId"`
			ParentSessionID string `json:"parentSessionId"`
			Model           struct {
				ModelID string `json:"modelID"`
			} `json:"model"`
		} `json:"metadata"`
	}
	if !decode(raw, &o) || o.Metadata.ParentSessionID == "" {
		return
	}
	f.ChildID, f.Model = o.Metadata.SessionID, o.Metadata.Model.ModelID
}

// piUsage reads the summed usage of a Pi subagent call's children, which
// the entire stream observer adds to the call's result.
func piUsage(f *taskFields, u update) {
	var e struct {
		SubagentUsage *tokenUsage `json:"subagentUsage"`
	}
	if raw := u.Meta["entire"]; len(raw) > 0 && decode(raw, &e) && e.SubagentUsage != nil {
		f.Tokens = e.SubagentUsage
	}
}

// cursorOutput reads Cursor's task result duration.
func cursorOutput(f *taskFields, raw json.RawMessage) {
	if f.Agent != agentCursor || !isObject(raw) {
		return
	}
	var o struct {
		DurationMs *int64 `json:"durationMs"`
	}
	if decode(raw, &o) && o.DurationMs != nil {
		f.DurationMs = o.DurationMs
	}
}

// resultPreview is a short preview of a tool call's output: its first text
// content block, else rawOutput as a string or its "output"/"content" text.
func resultPreview(u update) string {
	var blocks []struct {
		Content struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(u.Content, &blocks) == nil {
		for _, b := range blocks {
			if b.Content.Type == contentText && strings.TrimSpace(b.Content.Text) != "" {
				return preview(b.Content.Text)
			}
		}
	}
	var s string
	if json.Unmarshal(u.RawOutput, &s) == nil && strings.TrimSpace(s) != "" {
		return preview(s)
	}
	var o struct {
		Output  string `json:"output"`
		Content string `json:"content"`
	}
	if json.Unmarshal(u.RawOutput, &o) == nil {
		if t := strings.TrimSpace(o.Output); t != "" {
			return preview(t)
		}
		if t := strings.TrimSpace(o.Content); t != "" {
			return preview(t)
		}
	}
	return ""
}

// promptCap bounds the prompt and description kept on a task record (the
// stored message has them in full).
const promptCap = 4000

// capText cuts s to promptCap runes, marking the cut with "…".
func capText(s string) string {
	if r := []rune(s); len(r) > promptCap {
		return string(r[:promptCap]) + "…"
	}
	return s
}

// mergeFields applies f to tk: identity fields only when still unknown,
// measurements and the result whenever reported. It reports whether
// anything changed, and whether the child id was newly set.
func mergeFields(tk *task, f *taskFields) (changed, newChild bool) {
	set := func(dst *string, v string) {
		if *dst == "" && v != "" {
			*dst, changed = v, true
		}
	}
	set(&tk.Type, f.Type)
	if tk.Description == "" {
		set(&tk.Description, capText(f.Description))
	}
	if tk.Prompt == "" {
		set(&tk.Prompt, capText(f.Prompt))
	}
	set(&tk.Model, f.Model)
	if tk.ChildID == "" && f.ChildID != "" {
		tk.ChildID, changed, newChild = f.ChildID, true, true
	}
	set(&tk.hint, f.ChildHint)
	if f.Background && !tk.Background {
		tk.Background, changed = true, true
	}
	if f.ChildState != "" && f.ChildState != tk.ChildState {
		tk.ChildState, changed = f.ChildState, true
	}
	if f.DurationMs != nil && (tk.DurationMs == nil || *tk.DurationMs != *f.DurationMs) {
		tk.DurationMs, changed = f.DurationMs, true
	}
	if f.ToolUses != nil && (tk.ToolUses == nil || *tk.ToolUses != *f.ToolUses) {
		tk.ToolUses, changed = f.ToolUses, true
	}
	if f.Tokens != nil && (tk.Tokens == nil || *tk.Tokens != *f.Tokens) {
		tk.Tokens, changed = f.Tokens, true
	}
	if f.Result != "" && f.Result != tk.Result {
		tk.Result, changed = f.Result, true
	}
	return changed, newChild
}

// shortTask is the task id shown in the log's sub= field.
func shortTask(id string) string {
	if r := []rune(id); len(r) > 8 {
		return string(r[len(r)-8:])
	}
	return id
}
