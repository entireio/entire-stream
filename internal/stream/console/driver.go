// Package console is `entire stream <agent> --console`: the agent runs
// headless under a session host, a process of its own that drives it
// (prompts, permission answers, interrupts), shows it on every terminal
// attached to the host's socket, and reports it to entire-api for the
// session's page. It is the one exception to passive observation, and knows
// no agent: an agent's command implements Driver over its agent package.
package console

import "context"

// Driver drives one agent session for the console: it writes prompts,
// permission answers and interrupts to the agent, and reports what the
// agent does. An agent's command implements it over its agent package
// (internal/stream/claude over internal/claude's headless Claude); the
// console never knows which agent it drives.
type Driver interface {
	// Start runs the agent; on gets every report in order, from one
	// goroutine, until the agent exits.
	Start(on func(Report)) error
	// Prompt writes text as the user typed it (a slash command too).
	Prompt(text string) error
	// Interrupt stops the running turn.
	Interrupt() error
	// Answer answers a permission request. It never adds a rule.
	Answer(a Answer) error
	// End ends the session: a running turn is interrupted and its end
	// awaited, the agent's input closed, the agent stopped if it lingers;
	// each step bounded.
	End(ctx context.Context) error
	// Done is closed once the agent exited; Exit then says how.
	Done() <-chan struct{}
	Exit() Exit
}

// ReportKind is what the agent reported.
type ReportKind int

const (
	ReportTurnStart  ReportKind = iota + 1 // a turn started: Version, PermissionMode, Model
	ReportMessage                          // Message
	ReportPermission                       // Permission
	ReportTasks                            // the background tasks now: Tasks
	ReportSubagents                        // the subagents running now: Subagents
	ReportTurnEnd                          // Reason
	ReportOutput                           // a slash command's own reply: Text
)

// Report is one thing the agent did, in the console's terms.
type Report struct {
	Kind           ReportKind
	Version        string // the agent's version, as its turn reports it
	PermissionMode string // the agent's permission mode, verbatim ("default", "auto", "bypassPermissions", …)
	Model          string
	Text           string
	Message        Message
	Permission     Permission
	Tasks          []Task
	Subagents      []Subagent
	Reason         TurnReason
}

// TurnReason is how a turn ended (turn.end's reason).
type TurnReason string

const (
	TurnCompleted   TurnReason = "completed"
	TurnInterrupted TurnReason = "interrupted"
	TurnFailed      TurnReason = "failed"
)

// Message is an agent or user message: its parts, and the subagent call it
// belongs to (Parent) when it is a subagent's.
type Message struct {
	Role   string // assistant, user
	Parts  []Part
	Parent string
}

// Part kinds.
const (
	PartText       = "text"
	PartToolUse    = "tool_use"
	PartToolResult = "tool_result"
)

// Part is a text, a tool call (Tool, Summary: one line) or a tool result.
type Part struct {
	Kind                    string
	Text, Tool, Summary, ID string // ID: the tool call's
}

// Permission is a permission request; Summary is raw: the host redacts and
// cuts it. SubagentID and Subagent name the subagent asking, if any.
type Permission struct{ RequestID, Tool, Summary, SubagentID, Subagent string }

// Answer is the host's decision on a permission request.
type Answer struct {
	RequestID string
	Allow     bool
	Reason    string
}

// Task is a task the agent runs in the background: Command is what it
// runs, or its description.
type Task struct{ ID, Command string }

// Subagent is a subagent the agent runs; ToolUseID is the call that
// started it.
type Subagent struct{ ID, Description, Type, ToolUseID string }

// Exit is how the agent exited: its code and its last stderr line (raw: the
// host redacts it); Stopped when the driver stopped or ended it (an end it
// didn't follow, or any exit once End began), so its code is the driver's
// doing: an exit the host caused by ending is never a crash.
type Exit struct {
	Code     int
	LastLine string
	Stopped  bool
}
