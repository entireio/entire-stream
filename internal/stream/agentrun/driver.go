package agentrun

import "context"

// Driver drives an agent's session for the console, the one exception to
// passive observation: it writes prompts, interrupts and permission
// answers to the agent. An agent's command implements it over its agent
// package (internal/stream/claude over internal/claude); agentrun never
// knows which agent it drives.
type Driver interface {
	// Start runs the agent for session id (resume: continue it); on gets
	// every report in order, from one goroutine, until the agent exits.
	Start(ctx context.Context, id string, resume bool, on func(Report)) error
	Prompt(text string) error
	Interrupt() error
	Answer(a Answer) error
	// End ends the session: a running turn is interrupted and its end
	// awaited, the agent's input closed, the agent stopped if it lingers.
	End(ctx context.Context) error
	// Done is closed once the agent exited; Exit then says how.
	Done() <-chan struct{}
	Exit() AgentExit
}

// Historian is a Driver that can tell a resumed session's conversation so
// far (from its transcript), for the terminals that attach.
type Historian interface {
	History(id string) []Message
}

// ReportKind is what the agent reported.
type ReportKind int

const (
	ReportTurnStart  ReportKind = iota + 1 // a turn started: Version, PermissionMode, Commands, Hidden
	ReportCommands                         // the command list changed: Commands
	ReportRead                             // the agent took a prompt in: Text
	ReportMessage                          // Message
	ReportPermission                       // Permission
	ReportTasks                            // the background tasks now: Tasks
	ReportTurnEnd                          // Reason
	ReportOutput                           // a local command's reply: Text, Unavailable
	ReportCleared                          // the session continues as SessionID
	ReportTooOld                           // the agent's Version is below what the console needs: Version
	ReportSubagents                        // the subagents running now: Subagents
)

// Report is one thing the agent did, in the console's terms.
type Report struct {
	Kind                               ReportKind
	Text                               string
	Unavailable                        bool
	Version, PermissionMode, SessionID string
	ModeLabel                          string // PermissionMode as the terminal shows it ("Auto mode")
	Model                              string
	Subagents                          []RunningSubagent
	Commands                           []SlashCommand
	Hidden                             []string // commands that need the agent's own UI
	Message                            Message
	Permission                         Permission
	Tasks                              []BackgroundTask
	Reason                             TurnReason
}

// RunningSubagent is a subagent the agent runs; Background when it
// outlives its turn.
type RunningSubagent struct {
	ID, Description, Type, ToolUseID string // ToolUseID: the call that started it
	Background                       bool
}

// TurnReason is how a turn ended (turn.end's reason).
type TurnReason string

const (
	TurnCompleted   TurnReason = "completed"
	TurnInterrupted TurnReason = "interrupted"
	TurnFailed      TurnReason = "failed"
)

// SlashCommand is one of the agent's slash commands, for completion.
type SlashCommand struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// BackgroundTask is a task the agent runs in the background (host/state's
// backgroundTasks: Command is what it runs, or its description).
type BackgroundTask struct{ ID, Command string }

// Message is an agent or user message: its parts, and the subagent call it
// belongs to (Parent, Subagent's description) when it is a subagent's.
type Message struct {
	Role             string
	Parts            []Part
	Parent, Subagent string
}

// Part is a text, a tool call (Tool, Summary: one line) or a tool result.
type Part struct {
	Kind                    string // text, tool_use, tool_result
	Text, Tool, Summary, ID string // ID: the tool call's
	IsError                 bool
}

// Permission is a permission request; Summary is raw: the host redacts
// and cuts it. SubagentID and Subagent name the subagent asking, if any.
type Permission struct{ RequestID, Tool, Summary, SubagentID, Subagent string }

// Answer is the host's decision on a permission request.
type Answer struct {
	RequestID string
	Allow     bool
	Reason    string
}

// AgentExit is how the agent exited: its code, its last stderr line (raw:
// the host redacts it) and Wait's error.
type AgentExit struct {
	Code     int
	LastLine string
	Err      error
}
