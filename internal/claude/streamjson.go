package claude

import (
	"encoding/json"
	"hash/fnv"
	"regexp"
	"slices"
	"strconv"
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

	// A /compact may give earlier slash commands' replies again, which
	// the terminal already showed (seen live: /model's, before
	// "Compacted"). Only replies (lines with local_command_run) are
	// deduplicated: a reply whose uuid was given is a replay at any time;
	// one repeating a text said earlier is held until the turn shows what
	// it is. In a /compact turn (its own reply's command is compact, or a
	// manual compact_boundary) the held and later repeats of other commands
	// are dropped and its own reply said at once; otherwise the held are
	// said before the next output (the turn's result at the latest), or
	// when the output ends (flush).
	localIDs   map[string]bool // the replies' uuids
	localTexts map[uint64]bool // the replies' texts said, as 64-bit hashes
	compacting bool            // this turn is a /compact
	held       []Output        // repeats held in this turn, oldest first
}

// maxRemembered bounds each of the replies' sets: at it, the set is
// cleared and starts again (a replay of a reply from before may then show
// again).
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
	Compact        *struct {
		Trigger string `json:"trigger"`
	} `json:"compact_metadata"`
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
// Replies held as repeats are said before anything else the line says, so
// output keeps its order.
func (r *streamReader) parse(data []byte) []Output {
	if out := r.parseLine(data); len(out) > 0 {
		return append(r.flush(), out...)
	}
	return nil
}

func (r *streamReader) parseLine(data []byte) []Output {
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
		if l.Compact != nil && l.Compact.Trigger == "manual" {
			r.compacting, r.held = true, nil
		}
		return nil
	case l.Type == "result":
		r.compacting = false
		return []Output{{Kind: OutResult, Result: result(l.Subtype, l.TerminalReason)}}
	case l.Type == "control_request" && l.Request != nil && l.Request.Subtype == "can_use_tool":
		q := l.Request
		return []Output{{Kind: OutPermission, Permission: Permission{RequestID: l.RequestID, Tool: q.ToolName,
			Summary: permissionSummary(q.Desc, q.Input), ToolUseID: q.ToolUseID, SubagentID: q.AgentID,
			Subagent: r.subagents[q.AgentID], Input: q.Input}}}
	case (l.Type == "assistant" || l.Type == roleUser) && l.Message != nil:
		o := r.message(l)
		if o.Kind == OutLocal && len(l.LocalRun) > 0 {
			return r.reply(l.UUID, localCommand(l.LocalRun), o)
		}
		return []Output{o}
	}
	return nil
}

// reply is a slash command's reply as said now (see streamReader).
func (r *streamReader) reply(uuid, command string, o Output) []Output {
	if uuid != "" {
		if r.localIDs[uuid] {
			return nil
		}
		r.localIDs = remember(r.localIDs, uuid)
	}
	key := textHash(o.Text)
	switch {
	case command == "compact":
		r.compacting, r.held = true, nil
	case !r.localTexts[key]:
	case r.compacting:
		return nil
	default:
		r.held = append(r.held, o)
		return nil
	}
	r.localTexts = remember(r.localTexts, key)
	return []Output{o}
}

// flush is the replies held: at the turn's result, or when Claude's output
// ends.
func (r *streamReader) flush() []Output {
	out := r.held
	r.held = nil
	return out
}

// localCommand is local_command_run's command name: its first word, a
// leading "/" dropped ("/compact focus on X" is compact); "" when none.
func localCommand(raw json.RawMessage) string {
	var v struct {
		Command string `json:"command"`
	}
	_ = json.Unmarshal(raw, &v) //nolint:errcheck // an unreadable one names no command
	first, _, _ := strings.Cut(strings.TrimSpace(v.Command), " ")
	return strings.TrimPrefix(first, "/")
}

// textHash is a reply's text as remembered.
func textHash(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s)) // a hash never fails
	return h.Sum64()
}

// remember adds key to set, made, or cleared at maxRemembered, as needed.
func remember[K comparable](set map[K]bool, key K) map[K]bool {
	if set == nil || len(set) >= maxRemembered {
		set = map[K]bool{}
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

// permissionSummary is what a permission prompt shows: the command, the
// file, the pattern or the URL, else ExitPlanMode's plan, whole (the
// approver reads it; the console bounds it), else the description, else
// the input itself.
func permissionSummary(description string, input json.RawMessage) string {
	return summary(description, input, strings.TrimSpace)
}

// summary is permissionSummary with plan as what it says of a plan ("":
// nothing, as for an empty one).
func summary(description string, input json.RawMessage, plan func(string) string) string {
	var in map[string]any
	if json.Unmarshal(input, &in) != nil {
		in = nil
	}
	for _, key := range []string{"command", "file_path", "notebook_path", "path", "pattern", "url"} {
		if s, ok := in[key].(string); ok && s != "" {
			return s
		}
	}
	if p, ok := in["plan"].(string); ok {
		if s := plan(p); s != "" {
			return s
		}
	}
	if description != "" {
		return description
	}
	return string(input)
}

// atxHeading is a Markdown ATX heading's marks: 1 to 6 #, then a space.
var atxHeading = regexp.MustCompile(`^#{1,6}[ \t]+`)

// planLine is a plan's first line that says something, without a Markdown
// heading's marks, and how many lines more there are ("": an empty plan).
func planLine(plan string) string {
	first, more := "", 0
	for l := range strings.Lines(plan) {
		switch l = strings.TrimSpace(l); {
		case l == "":
		case first == "":
			first = atxHeading.ReplaceAllString(l, "")
		default:
			more++
		}
	}
	switch {
	case first == "" || more == 0:
		return first
	case more == 1:
		return first + " (1 more line)"
	}
	return first + " (" + strconv.Itoa(more) + " more lines)"
}

// ToolSummary is a tool call's one line, as permissionSummary but for a
// plan: its first line (planLine).
func ToolSummary(input json.RawMessage) string {
	var in struct {
		Description string `json:"description"`
	}
	if json.Unmarshal(input, &in) != nil {
		in.Description = ""
	}
	return summary(in.Description, input, planLine)
}

// localTags are the wrappers Claude puts around a slash command's reply.
var localTags = regexp.MustCompile(`</?local-command-(stdout|stderr|caveat)>`)

// stripTags drops <local-command-stdout> and the like, nothing else.
func stripTags(s string) string { return localTags.ReplaceAllString(s, "") }
