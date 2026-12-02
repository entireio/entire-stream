package claude

import (
	"encoding/json"
	"slices"
	"strings"
)

// The headless Claude's stdout, as the console needs it. These are the
// package's own types; internal/stream/claude adapts them to the console's.

// OutputKind is what a stdout line said.
type OutputKind int

const (
	OutInit       OutputKind = iota + 1 // a turn starts: Init
	OutCommands                         // command descriptions changed: Init.Commands
	OutReplay                           // Claude took a prompt in: Text
	OutMessage                          // an assistant or user message: Message
	OutPermission                       // a can_use_tool request: Permission
	OutTasks                            // the background tasks: Tasks
	OutResult                           // the turn ended: Result
	OutLocal                            // a local command's reply: Text, Unavailable
	OutReset                            // /clear: the session continues as Text
	OutSubagents                        // the subagents running now: Subagents
)

type Output struct {
	Kind        OutputKind
	Init        Init
	Text        string
	Unavailable bool
	Message     Message
	Permission  Permission
	Tasks       []Task
	Result      Result
	Subagents   []Subagent
}

type Init struct {
	Version, PermissionMode, SessionID string
	Model                              string    // the turn's model
	Commands                           []Command // without Hidden
	Hidden                             []string  // terminal_slash_commands: need Claude's own UI
}

type Command struct{ Name, Description string }

type Message struct {
	Role     string // assistant, user
	Blocks   []Block
	Parent   string // the Agent call's tool_use_id, for a subagent's message
	Subagent string // that subagent's description, when known
}

// Block kinds.
const (
	BlockText       = "text"
	BlockToolUse    = "tool_use"
	BlockToolResult = "tool_result"
)

// typeSystem is a system line's type.
const typeSystem = "system"

// Block is one block of a message.
type Block struct {
	Kind      string // text, tool_use, tool_result
	Text      string
	Tool      string
	ToolUseID string
	Input     json.RawMessage
	IsError   bool
}

type Permission struct {
	RequestID, Tool, Summary, ToolUseID string
	SubagentID, Subagent                string // agent_id (the subagent's task_id) and its description, when set
	Input                               json.RawMessage
}

type Task struct{ ID, Kind, Description string }

// Subagent is a subagent Claude runs (an Agent call's task): its task ID,
// description and type, the tool_use_id of the Agent call that started it;
// Background when it outlives the turn.
type Subagent struct {
	ID, Description, Type, ToolUseID string
	Background                       bool
}

type Result struct {
	Reason string // completed, interrupted, failed
	Detail string // terminal_reason
}

// streamReader turns stdout lines into Outputs, remembering what later
// lines refer to: subagents by task, command descriptions, the session.
type streamReader struct {
	session      string
	reset        bool
	subagents    map[string]string // task_id → description
	byToolUse    map[string]string // Agent tool_use_id → description
	descriptions map[string]string // command → description
	running      []Subagent        // the subagents running now, oldest first
	hidden       []string
	commands     []string
}

type line struct {
	Type           string   `json:"type"`
	Subtype        string   `json:"subtype"`
	SessionID      string   `json:"session_id"`
	Version        string   `json:"claude_code_version"`
	PermissionMode string   `json:"permissionMode"`
	Model          string   `json:"model"`
	SubagentType   string   `json:"subagent_type"`
	Backgrounded   bool     `json:"is_backgrounded"`
	SlashCommands  []string `json:"slash_commands"`
	TerminalOnly   []string `json:"terminal_slash_commands"`
	Commands       []struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	} `json:"commands"`
	Message      *rawMessage     `json:"message"`
	Parent       *string         `json:"parent_tool_use_id"`
	AgentID      string          `json:"agent_id"`
	IsReplay     bool            `json:"isReplay"`
	LocalRun     json.RawMessage `json:"local_command_run"`
	LocalOutcome *struct {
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
	var out []Output
	// A session ID that couldn't name a session (a path, a device name)
	// never becomes the one /clear continues as: the host names its state
	// files after it.
	if l.SessionID != "" && validSessionID(l.SessionID) == nil {
		if r.reset && r.session != "" && l.SessionID != r.session {
			out = append(out, Output{Kind: OutReset, Text: l.SessionID})
			r.reset = false
		}
		if r.session == "" || !r.reset {
			r.session = l.SessionID
		}
	}
	switch {
	case l.Type == "conversation_reset":
		r.reset = true // the new ID comes with the next line's session_id
	case l.Type == typeSystem && l.Subtype == "init":
		r.commands, r.hidden = l.SlashCommands, l.TerminalOnly
		out = append(out, Output{Kind: OutInit, Init: Init{Version: l.Version, PermissionMode: l.PermissionMode, Model: l.Model,
			SessionID: l.SessionID, Commands: r.commandList(), Hidden: l.TerminalOnly}})
	case l.Type == typeSystem && l.Subtype == "commands_changed":
		if r.descriptions == nil {
			r.descriptions = map[string]string{}
		}
		for _, c := range l.Commands {
			r.descriptions[c.Name] = c.Description
		}
		out = append(out, Output{Kind: OutCommands, Init: Init{Commands: r.commandList()}})
	case l.Type == typeSystem && l.Subtype == "task_started" && l.TaskType == "local_agent":
		if r.subagents == nil {
			r.subagents, r.byToolUse = map[string]string{}, map[string]string{}
		}
		r.subagents[l.TaskID], r.byToolUse[l.ToolUseID] = l.Description, l.Description
		r.running = append(r.running, Subagent{ID: l.TaskID, Description: l.Description, Type: l.SubagentType, ToolUseID: l.ToolUseID, Background: l.Backgrounded})
		out = append(out, Output{Kind: OutSubagents, Subagents: slices.Clone(r.running)})
	case l.Type == typeSystem && l.Subtype == "task_notification" && slices.ContainsFunc(r.running, func(s Subagent) bool { return s.ID == l.TaskID }):
		r.running = slices.DeleteFunc(r.running, func(s Subagent) bool { return s.ID == l.TaskID })
		out = append(out, Output{Kind: OutSubagents, Subagents: slices.Clone(r.running)})
	case l.Type == typeSystem && l.Subtype == "background_tasks_changed":
		tasks := []Task{}
		for _, t := range l.Tasks {
			tasks = append(tasks, Task{ID: t.TaskID, Kind: t.TaskType, Description: t.Description})
		}
		out = append(out, Output{Kind: OutTasks, Tasks: tasks})
	case l.Type == "result":
		out = append(out, Output{Kind: OutResult, Result: result(l.Subtype, l.TerminalReason)})
	case l.Type == "control_request" && l.Request != nil && l.Request.Subtype == "can_use_tool":
		q := l.Request
		out = append(out, Output{Kind: OutPermission, Permission: Permission{RequestID: l.RequestID, Tool: q.ToolName,
			Summary: permissionSummary(q.Desc, q.Input), ToolUseID: q.ToolUseID, SubagentID: q.AgentID, Subagent: r.subagents[q.AgentID], Input: q.Input}})
	case (l.Type == "assistant" || l.Type == roleUser) && l.Message != nil:
		out = append(out, r.message(l)...)
	}
	return out
}

func (r *streamReader) message(l line) []Output {
	text := contentText(l.Message.Content)
	switch {
	case l.LocalOutcome != nil && l.LocalOutcome.Kind == "unavailable_headless":
		return []Output{{Kind: OutLocal, Text: text, Unavailable: true}}
	case len(l.LocalRun) > 0 || l.Message.Model == "<synthetic>":
		return []Output{{Kind: OutLocal, Text: strings.TrimSpace(stripTags(text))}}
	case l.IsReplay:
		return []Output{{Kind: OutReplay, Text: text}}
	}
	m := Message{Role: l.Message.Role, Blocks: blocks(l.Message.Content)}
	if l.Parent != nil {
		m.Parent = *l.Parent
		m.Subagent = r.byToolUse[m.Parent]
	}
	return []Output{{Kind: OutMessage, Message: m}}
}

// commandList is the commands Claude offers, without those that need its
// own UI, with the descriptions known so far.
func (r *streamReader) commandList() []Command {
	var out []Command
	for _, c := range r.commands {
		if !slices.Contains(r.hidden, c) {
			out = append(out, Command{Name: c, Description: r.descriptions[c]})
		}
	}
	return out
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
		return Result{Reason: "failed", Detail: subtype + " " + reason}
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
		case "tool_use":
			out = append(out, Block{Kind: BlockToolUse, Tool: it.Name, ToolUseID: it.ID, Input: it.Input})
		case "tool_result":
			out = append(out, Block{Kind: BlockToolResult, ToolUseID: it.ToolUseID, Text: contentText(it.Content), IsError: it.IsError})
		}
	}
	return out
}

// permissionSummary is the one line a permission card shows: the command,
// the file, else the description or the input itself.
func permissionSummary(description string, input json.RawMessage) string {
	var in map[string]any
	if json.Unmarshal(input, &in) != nil {
		in = nil // an odd input falls through to itself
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

// stripTags drops <local-command-stdout> and the like.
func stripTags(s string) string {
	for {
		i := strings.Index(s, "<")
		j := strings.Index(s, ">")
		if i < 0 || j < i {
			return s
		}
		s = s[:i] + s[j+1:]
	}
}

// ToolSummary is a tool call's one line: its command, file, pattern or
// URL, else its description, else its input.
func ToolSummary(input json.RawMessage) string {
	var in struct {
		Description string `json:"description"`
	}
	if json.Unmarshal(input, &in) != nil {
		in.Description = "" // as permissionSummary
	}
	return permissionSummary(in.Description, input)
}
