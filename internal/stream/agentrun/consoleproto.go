package agentrun

// The host-client protocol: JSON lines over the local connection (an
// in-memory pipe in PR 1, the per-user socket in PR 2).
//
// Host → client: history (the conversation so far, then the pending
// permission), message, permission, turn, status, commands.
// Client → host: prompt, answer, interrupt, detach.

// wireMsg is one line of either direction.
type wireMsg struct {
	Type string `json:"type"`
	// host → client
	Lines      []wireMsg       `json:"lines,omitempty"` // history: earlier messages and permissions, in order
	Line       *Line           `json:"line,omitempty"`
	Permission *PermissionView `json:"permission,omitempty"`
	Turn       *TurnView       `json:"turn,omitempty"`
	Status     *StatusView     `json:"status,omitempty"`
	Commands   []SlashCommand  `json:"commands,omitempty"`
	Code       int             `json:"code,omitempty"`    // ended: the agent's exit status when it failed
	Ref        string          `json:"ref,omitempty"`     // history: the session's reference (claude:<id>), to reattach
	Machine    string          `json:"machine,omitempty"` // history: the host's machine and checkout, for a host gone
	Path       string          `json:"path,omitempty"`
	// client → host
	Text      string `json:"text,omitempty"`
	RequestID string `json:"requestId,omitempty"`
	Allow     bool   `json:"allow,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// Line is one printed line of the session.
type Line struct {
	Kind  string `json:"kind"` // prompt, text, tool, output, notice, failure
	Text  string `json:"text"`
	Fix   string `json:"fix,omitempty"`
	Via   string `json:"via,omitempty"`   // "web" for a prompt typed on entire.com
	Depth int    `json:"depth,omitempty"` // 1 inside a subagent
	Note  string `json:"note,omitempty"`  // a mid-turn prompt's
}

// PermissionView is a permission card; Outcome is empty while it waits.
type PermissionView struct {
	RequestID string `json:"requestId"`
	Tool      string `json:"tool"`
	Summary   string `json:"summary"`
	Subagent  string `json:"subagent,omitempty"`
	Outcome   string `json:"outcome,omitempty"`
	Fix       string `json:"fix,omitempty"` // what to do about the outcome (an expired request)
	Web       bool   `json:"web,omitempty"` // also answerable on entire.com
}

type TurnView struct {
	ID     string     `json:"id"`
	Active bool       `json:"active"`
	Reason TurnReason `json:"reason,omitempty"`
}

type StatusView struct {
	Phase      string `json:"phase"`           // active, idle, stopped
	Mode       string `json:"mode,omitempty"`  // the agent's mode, readable ("Auto mode")
	Agent      string `json:"agent,omitempty"` // the agent and its version ("Claude Code 2.1.333")
	WebControl string `json:"webControl"`      // on, off, view-only, unsupported
	Tasks      int    `json:"tasks"`
	Subagents  int    `json:"subagents"`
}

const (
	msgHistory    = "history"
	msgMessage    = "message"
	msgPermission = "permission"
	msgTurn       = "turn"
	msgStatus     = "status"
	msgCommands   = "commands"
	msgPrompt     = "prompt"
	msgAnswer     = "answer"
	msgInterrupt  = "interrupt"
	msgDetach     = "detach"
	msgEnded      = "ended"    // host → client: the session ended (Code)
	msgDetached   = "detached" // host → client: this terminal is detached
)

// Line kinds.
const (
	linePrompt  = "prompt"
	lineText    = "text"
	lineTool    = "tool"
	lineOutput  = "output"
	lineNotice  = "notice"
	lineFailure = "failure"
)

// roleUser is a user message's Role.
const roleUser = "user"

// Part kinds (Part.Kind), as the agent packages give them.
const (
	partText       = "text"
	partToolUse    = "tool_use"
	partToolResult = "tool_result"
)

// midTurnNote is a prompt's note when the agent is busy (spec: no queue,
// it joins the running turn).
const midTurnNote = "sent · %s reads it after the current step"
