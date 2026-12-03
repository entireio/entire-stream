package agentrun

import (
	"strings"
	"unicode/utf8"

	"github.com/entireio/cli/redact"
)

// FailureKind keys the failure catalogue: the failure control event's kind
// and host/state's lastError.kind (the wire contract's keys). These are
// the console's own; an agent's command names its own (AgentFailures).
type FailureKind string

const (
	FailOffline          FailureKind = "offline" // the server's (the host's heartbeats stopped); the page shows it
	FailLoginExpired     FailureKind = "login_expired"
	FailRepoNotOnboarded FailureKind = "repo_not_onboarded"
	FailAlreadyRunning   FailureKind = "already_running" // another host runs the session (409 host_connected)
)

// AgentFailures are the agent's own failures, which only its command
// names and words: the agent exiting by itself, and its version below the
// console's minimum.
type AgentFailures struct {
	Exited FailureKind // Failure.LastErrorLine is its last stderr line
	TooOld FailureKind // Failure.Version ("" when it is missing) and MinVersion
	// Message is what happened and the fix, for those kinds.
	Message func(Failure) (what, fix string)
}

// keyMachine is the machine's key in failure values and control events.
const keyMachine = "machine"

// OnboardDocs is where onboarding a repo is explained.
const OnboardDocs = "https://docs.entire.com"

// Failure is a failure with its real values. Message is what the terminal
// prints; the page renders the same texts from Kind and Values.
type Failure struct {
	Kind          FailureKind `json:"kind"`
	Agent         string      `json:"agent,omitempty"`   // "Claude"
	Product       string      `json:"product,omitempty"` // "Claude Code"
	Program       string      `json:"program,omitempty"` // "claude": entire stream claude:<id>
	Session       string      `json:"session,omitempty"`
	Path          string      `json:"path,omitempty"`
	Machine       string      `json:"machine,omitempty"`
	Version       string      `json:"version,omitempty"`
	MinVersion    string      `json:"minVersion,omitempty"`
	LastErrorLine string      `json:"lastErrorLine,omitempty"` // the agent's last stderr line, redacted: the terminal's only, never sent to entire-api
	Stale         bool        `json:"stale,omitempty"`         // already_running: that host, on this machine, crashed (entire-api holds the session for it a while)
	Onboard       string      `json:"onboard,omitempty"`       // the onboarding command
	// Explain words the kinds the catalogue doesn't know: the agent's own
	// (AgentFailures.Message). Not sent in a handshake: the command sets
	// its own.
	Explain func(Failure) (what, fix string) `json:"-"`
}

// Ref is the command that resumes the session: entire stream <program>:<id>.
func (f Failure) Ref() string { return "entire stream " + f.Program + ":" + f.Session }

// Message is what happened and the fix ("" when there is nothing to do).
func (f Failure) Message() (what, fix string) {
	switch f.Kind {
	case FailOffline:
		return "Offline · " + f.Machine + ": the session is paused there", "Wake the machine or check its connection; it reconnects by itself"
	case FailLoginExpired:
		return "Entire login expired. Your session keeps running here, but the web can't see or control it", "Run entire login in any terminal; it resumes by itself"
	case FailAlreadyRunning:
		if f.Stale {
			return "The previous host on " + f.Machine + " stopped; Entire will release the session within a minute. Try again shortly", ""
		}
		return "This session is already running on " + f.Machine, "Run " + f.Ref() + " there to attach; entire stream list --live shows where"
	case FailRepoNotOnboarded:
		return "This repo isn't on Entire yet", "Run " + f.Onboard + ", then check it with entire repo view --json (" + OnboardDocs + ")"
	}
	if f.Explain != nil {
		return f.Explain(f)
	}
	return "", ""
}

// Values are the failure's non-empty values under the contract's keys.
func (f Failure) Values() map[string]string {
	v := map[string]string{}
	for k, s := range map[string]string{"sessionId": f.Session, "path": f.Path, keyMachine: f.Machine, "version": f.Version,
		"minVersion": f.MinVersion} {
		if s != "" {
			v[k] = s
		}
	}
	return v
}

// maxSummaryBytes bounds a permission summary (16 KiB).
const maxSummaryBytes = 16 << 10

// RedactLine is s with secrets replaced (the CLI's built-in rules, as the
// transcript stream redacts), and whether anything was.
func RedactLine(s string) (string, bool) {
	r := redact.String(s)
	return r, r != s
}

// Summarize redacts and cuts a permission summary.
func Summarize(s string) (summary string, truncated, redacted bool) {
	summary, redacted = RedactLine(s)
	if len(summary) > maxSummaryBytes {
		n := maxSummaryBytes
		for n > 0 && !utf8.RuneStart(summary[n]) {
			n--
		}
		summary, truncated = summary[:n], true
	}
	return strings.TrimSpace(summary), truncated, redacted
}
