package claude

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
)

// The headless Claude's stdout (stream-JSON), as the console needs it.
// These are this package's own types; internal/stream/claude adapts them to
// the console's.

// OutputKind is what a stdout line said.
type OutputKind int

const (
	OutInit       OutputKind = iota + 1 // a turn starts: Init
	OutMessage                          // an assistant or user message: Message
	OutPermission                       // a can_use_tool request: Permission
	OutTasks                            // the background tasks now: Tasks
	OutResult                           // the turn ended: Result
	OutLocal                            // a local (slash) command's reply: Text
	OutSubagents                        // the subagents running now: Subagents
)

// Output is one thing a stdout line said.
type Output struct {
	Kind       OutputKind
	Init       Init
	Text       string
	Message    Message
	Permission Permission
	Tasks      []Task
	Result     Result
	Subagents  []Subagent
}

// Init is a turn's start: Claude's version, its permission mode as it
// reports it ("default", "acceptEdits", "plan", "bypassPermissions",
// "auto", …) and the model.
type Init struct {
	Version, PermissionMode, Model, SessionID string
}

// Message is an assistant or user message; Parent is the Agent call's
// tool_use_id for a subagent's message.
type Message struct {
	Role   string // assistant, user
	Blocks []Block
	Parent string
}

// Block kinds.
const (
	BlockText       = "text"
	BlockToolUse    = "tool_use"
	BlockToolResult = "tool_result"
)

// Block is one block of a message.
type Block struct {
	Kind      string // BlockText, BlockToolUse, BlockToolResult
	Text      string
	Tool      string
	ToolUseID string
	Input     json.RawMessage
	IsError   bool
}

// Permission is a can_use_tool request: the tool, its one-line summary
// (raw: the console redacts and cuts it), its input (given back on allow)
// and the subagent asking, if any.
type Permission struct {
	RequestID, Tool, Summary, ToolUseID string
	SubagentID, Subagent                string
	Input                               json.RawMessage
}

// Task is a background task.
type Task struct{ ID, Kind, Description string }

// Subagent is a subagent Claude runs (an Agent call's task).
type Subagent struct {
	ID, Description, Type, ToolUseID string
	Background                       bool
}

// Result is how a turn ended: completed, interrupted or failed.
type Result struct {
	Reason string
	Detail string // terminal_reason
}

// The stream-JSON keys and values the driver reads and writes.
const (
	keyType    = "type"
	roleUser   = "user"
	typeSystem = "system"
)

// streamReader turns stdout lines into Outputs, remembering what later
// lines refer to: subagents by task, and the local replies already said.
type streamReader struct {
	subagents map[string]string // task_id → description
	running   []Subagent        // the subagents running now, oldest first

	// A compaction (/compact) may give earlier slash commands' replies
	// again, which the terminal already showed (seen live: /model's after
	// /model then /compact). Its compact_boundary line starts it: until the
	// turn's result, a reply already said is held, and said only when it
	// is the turn's last (/compact's own reply, said before). A uuid
	// already given is a replay at any time.
	localIDs   map[string]bool // the local replies' uuids
	localTexts map[string]bool // the local replies' texts said
	compacting bool
	held       *Output
}

// maxRemembered bounds each of the local replies' sets: past it, a set
// starts again (a replay then may show again).
const maxRemembered = 4096

type line struct {
	Type           string          `json:"type"`
	Subtype        string          `json:"subtype"`
	SessionID      string          `json:"session_id"`
	Version        string          `json:"claude_code_version"`
	PermissionMode string          `json:"permissionMode"`
	Model          string          `json:"model"`
	SubagentType   string          `json:"subagent_type"`
	Backgrounded   bool            `json:"is_backgrounded"`
	Message        *rawMessage     `json:"message"`
	Parent         *string         `json:"parent_tool_use_id"`
	UUID           string          `json:"uuid"`
	LocalRun       json.RawMessage `json:"local_command_run"`
	LocalOutcome   *struct {
		Kind string `json:"kind"`
	} `json:"local_command_outcome"`
	TaskID      string `json:"task_id"`
	ToolUseID   string `json:"tool_use_id"`
	Description string `json:"description"`
	TaskType    string `json:"task_type"`
	Tasks       []struct {
		TaskID      string `json:"task_id"`
		TaskType    string `json:"task_type"`
		Description string `json:"description"`
	} `json:"tasks"`
	TerminalReason *string `json:"terminal_reason"`
	RequestID      string  `json:"request_id"`
	Request        *struct {
		Subtype   string          `json:"subtype"`
		ToolName  string          `json:"tool_name"`
		Input     json.RawMessage `json:"input"`
		Desc      string          `json:"description"`
		ToolUseID string          `json:"tool_use_id"`
		AgentID   string          `json:"agent_id"`
	} `json:"request"`
}

type rawMessage struct {
	Model   string          `json:"model"`
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// parse reads one stdout line; unknown or unreadable lines give nothing.
func (r *streamReader) parse(data []byte) []Output {
	var l line
	if json.Unmarshal(data, &l) != nil {
		return nil
	}
	switch {
	case l.Type == typeSystem && l.Subtype == "init":
		return []Output{{Kind: OutInit, Init: Init{Version: l.Version, PermissionMode: l.PermissionMode, Model: l.Model, SessionID: l.SessionID}}}
	case l.Type == typeSystem && l.Subtype == "task_started" && l.TaskType == "local_agent":
		if r.subagents == nil {
			r.subagents = map[string]string{}
		}
		r.subagents[l.TaskID] = l.Description
		r.running = append(r.running, Subagent{ID: l.TaskID, Description: l.Description, Type: l.SubagentType, ToolUseID: l.ToolUseID, Background: l.Backgrounded})
		return []Output{{Kind: OutSubagents, Subagents: slices.Clone(r.running)}}
	case l.Type == typeSystem && l.Subtype == "task_notification" && slices.ContainsFunc(r.running, func(s Subagent) bool { return s.ID == l.TaskID }):
		r.running = slices.DeleteFunc(r.running, func(s Subagent) bool { return s.ID == l.TaskID })
		return []Output{{Kind: OutSubagents, Subagents: slices.Clone(r.running)}}
	case l.Type == typeSystem && l.Subtype == "background_tasks_changed":
		tasks := []Task{}
		for _, t := range l.Tasks {
			tasks = append(tasks, Task{ID: t.TaskID, Kind: t.TaskType, Description: t.Description})
		}
		return []Output{{Kind: OutTasks, Tasks: tasks}}
	case l.Type == typeSystem && l.Subtype == "compact_boundary":
		r.compacting = true
		return nil
	case l.Type == "result":
		out := []Output{{Kind: OutResult, Result: result(l.Subtype, l.TerminalReason)}}
		if r.held != nil {
			out = append([]Output{*r.held}, out...)
		}
		r.compacting, r.held = false, nil
		return out
	case l.Type == "control_request" && l.Request != nil && l.Request.Subtype == "can_use_tool":
		q := l.Request
		return []Output{{Kind: OutPermission, Permission: Permission{RequestID: l.RequestID, Tool: q.ToolName,
			Summary: permissionSummary(q.Desc, q.Input), ToolUseID: q.ToolUseID, SubagentID: q.AgentID,
			Subagent: r.subagents[q.AgentID], Input: q.Input}}}
	case (l.Type == "assistant" || l.Type == roleUser) && l.Message != nil:
		o := r.message(l)
		if o.Kind == OutLocal {
			return r.local(l.UUID, o)
		}
		return []Output{o}
	}
	return nil
}

// local is a local reply as said: nothing for a replay (a uuid already
// given, or in a compaction a text already said: held, see streamReader).
func (r *streamReader) local(uuid string, o Output) []Output {
	if uuid != "" {
		if r.localIDs[uuid] {
			return nil
		}
		r.localIDs = remember(r.localIDs, uuid)
	}
	if r.compacting && r.localTexts[o.Text] {
		r.held = &o
		return nil
	}
	r.held = nil
	r.localTexts = remember(r.localTexts, o.Text)
	return []Output{o}
}

// remember adds key to set, made or started again as needed.
func remember(set map[string]bool, key string) map[string]bool {
	if set == nil || len(set) >= maxRemembered {
		set = map[string]bool{}
	}
	set[key] = true
	return set
}

func (r *streamReader) message(l line) Output {
	text := contentText(l.Message.Content)
	switch {
	case l.LocalOutcome != nil && l.LocalOutcome.Kind == "unavailable_headless":
		return Output{Kind: OutLocal, Text: text}
	case len(l.LocalRun) > 0 || l.Message.Model == "<synthetic>":
		return Output{Kind: OutLocal, Text: strings.TrimSpace(stripTags(text))}
	}
	m := Message{Role: l.Message.Role, Blocks: blocks(l.Message.Content)}
	if l.Parent != nil {
		m.Parent = *l.Parent
	}
	return Output{Kind: OutMessage, Message: m}
}

func result(subtype string, terminal *string) Result {
	reason := ""
	if terminal != nil {
		reason = *terminal
	}
	switch {
	case subtype == "success":
		return Result{Reason: "completed", Detail: reason}
	case subtype == "error_during_execution" && strings.HasPrefix(reason, "aborted_"):
		return Result{Reason: "interrupted", Detail: reason}
	default:
		return Result{Reason: "failed", Detail: strings.TrimSpace(subtype + " " + reason)}
	}
}

// contentText is a message's text: a plain string, or its text blocks.
func contentText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var b []string
	for _, bl := range blocks(raw) {
		if bl.Kind == BlockText {
			b = append(b, bl.Text)
		}
	}
	return strings.Join(b, "\n")
}

func blocks(raw json.RawMessage) []Block {
	var items []struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Input     json.RawMessage `json:"input"`
		ToolUseID string          `json:"tool_use_id"`
		Content   json.RawMessage `json:"content"`
		IsError   bool            `json:"is_error"`
	}
	if json.Unmarshal(raw, &items) != nil {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return []Block{{Kind: BlockText, Text: s}}
		}
		return nil
	}
	var out []Block
	for _, it := range items {
		switch it.Type {
		case BlockText:
			out = append(out, Block{Kind: BlockText, Text: it.Text})
		case BlockToolUse:
			out = append(out, Block{Kind: BlockToolUse, Tool: it.Name, ToolUseID: it.ID, Input: it.Input})
		case BlockToolResult:
			out = append(out, Block{Kind: BlockToolResult, ToolUseID: it.ToolUseID, Text: contentText(it.Content), IsError: it.IsError})
		}
	}
	return out
}

// permissionSummary is the one line a permission prompt shows: the
// command, the file, the pattern or the URL, else the description, else the
// input itself.
func permissionSummary(description string, input json.RawMessage) string {
	var in map[string]any
	if json.Unmarshal(input, &in) != nil {
		in = nil
	}
	for _, key := range []string{"command", "file_path", "notebook_path", "path", "pattern", "url"} {
		if s, ok := in[key].(string); ok && s != "" {
			return s
		}
	}
	if description != "" {
		return description
	}
	return string(input)
}

// ToolSummary is a tool call's one line, as permissionSummary.
func ToolSummary(input json.RawMessage) string {
	var in struct {
		Description string `json:"description"`
	}
	if json.Unmarshal(input, &in) != nil {
		in.Description = ""
	}
	return permissionSummary(in.Description, input)
}

// localTags are the wrappers Claude puts around a slash command's reply.
var localTags = regexp.MustCompile(`</?local-command-(stdout|stderr|caveat)>`)

// stripTags drops <local-command-stdout> and the like, nothing else.
func stripTags(s string) string { return localTags.ReplaceAllString(s, "") }
