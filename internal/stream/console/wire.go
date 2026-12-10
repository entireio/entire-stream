package console

// The terminal protocol: JSON lines over the host's socket.
//
// Host → terminal: state first (the status, the permissions still open
// from before the kept entries and how many entries it replays; again
// after falling behind), then the message list's entries (line,
// permission, status), and last ended (the session ended: Code) or
// detached (this terminal left).
// Terminal → host: prompt, answer, interrupt, detach, end_when_idle (its
// input, no terminal, ended: end the session once no turn runs).

// wireMsg is one line of either direction.
type wireMsg struct {
	Type string `json:"type"`
	// host → terminal
	Line       *Line           `json:"line,omitempty"`
	Permission *PermissionView `json:"permission,omitempty"`
	Status     *StatusView     `json:"status,omitempty"`
	Lines      []wireMsg       `json:"lines,omitempty"` // state: the permissions open from before the kept entries
	// Replayed (state): how many of the messages that follow are the kept
	// entries, history from before this read; the rest is live. A
	// resolution in the history makes no answer late.
	Replayed int `json:"replayed,omitempty"`
	Code     int `json:"code,omitempty"` // ended: the agent's exit status when it failed
	// terminal → host
	Text      string `json:"text,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Allow     bool   `json:"allow,omitempty"`
}

// Message types.
const (
	msgState       = "state"
	msgLine        = "line"
	msgPermission  = "permission"
	msgStatus      = "status"
	msgEnded       = "ended"
	msgDetached    = "detached"
	msgPrompt      = "prompt"
	msgAnswer      = "answer"
	msgInterrupt   = "interrupt"
	msgDetach      = "detach"
	msgEndWhenIdle = "end_when_idle"
)

// Line is one printed line of the session.
type Line struct {
	Kind  string `json:"kind"` // prompt, page_prompt, text, tool, output, notice, failure
	Text  string `json:"text"`
	Fix   string `json:"fix,omitempty"`
	Depth int    `json:"depth,omitempty"` // 1 inside a subagent
}

// Line kinds.
const (
	linePrompt     = "prompt"
	linePagePrompt = "page_prompt" // a prompt the session's page sent
	lineText       = "text"
	lineTool       = "tool"
	lineOutput     = "output"
	lineNotice     = "notice"
	lineFailure    = "failure"
)

// PermissionView is a permission prompt; Outcome is empty while it waits.
type PermissionView struct {
	RequestID string `json:"request_id"`
	Tool      string `json:"tool"`
	Summary   string `json:"summary"`
	Subagent  string `json:"subagent,omitempty"`
	Outcome   string `json:"outcome,omitempty"` // allowed, denied, expired
}

// The host's phases (host/state's phase and the status line's).
const (
	phaseActive = "active"
	phaseIdle   = "idle"
	phaseEnded  = "ended"
)

// StatusView is the status line.
type StatusView struct {
	Phase string `json:"phase"`           // active, idle, ended
	Mode  string `json:"mode,omitempty"`  // the agent's permission mode, as its last turn reported it
	Agent string `json:"agent,omitempty"` // the agent and its version ("Claude Code 2.1.3")
}

// maxTerminalLine bounds a single line sent over the local socket or read
// from a non-terminal input.
const maxTerminalLine = 1 << 20
