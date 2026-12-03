package agentrun

import (
	"strings"
	"unicode/utf8"

	"github.com/entireio/cli/redact"
)

// FailureKind keys the failure catalogue: the failure control event's kind
// and host/state's lastError.kind (the wire contract's keys).
type FailureKind string

const (
	FailClaudeExited     FailureKind = "claude_exited"
	FailOffline          FailureKind = "offline" // the server's (the host's heartbeats stopped); the page shows it
	FailLoginExpired     FailureKind = "login_expired"
	FailClaudeVersion    FailureKind = "claude_version" // Version "" when claude is missing
	FailRepoNotOnboarded FailureKind = "repo_not_onboarded"
	FailAlreadyRunning   FailureKind = "already_running" // another host runs the session (409 host_connected)
)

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
	Update        string      `json:"update,omitempty"`        // "claude update"
	Install       string      `json:"install,omitempty"`       // the install command
	Onboard       string      `json:"onboard,omitempty"`       // the onboarding command
}

func (f Failure) ref() string { return "entire stream " + f.Program + ":" + f.Session }

// Message is what happened and the fix ("" when there is nothing to do).
func (f Failure) Message() (what, fix string) {
	rerun := "rerun entire stream " + f.Program + " --console"
	switch f.Kind {
	case FailClaudeExited:
		what = f.Agent + " stopped"
		if f.LastErrorLine != "" {
			what += ": " + f.LastErrorLine
		}
		return what, "Run " + f.ref() + " in " + f.Path + " on " + f.Machine
	case FailOffline:
		return "Offline · " + f.Machine + ": the session is paused there", "Wake the machine or check its connection; it reconnects by itself"
	case FailLoginExpired:
		return "Entire login expired. Your session keeps running here, but the web can't see or control it", "Run entire login in any terminal; it resumes by itself"
	case FailAlreadyRunning:
		if f.Stale {
			return "The previous host on " + f.Machine + " stopped; Entire will release the session within a minute. Try again shortly", ""
		}
		return "This session is already running on " + f.Machine, "Run " + f.ref() + " there to attach; entire stream list --live shows where"
	case FailClaudeVersion:
		if f.Version == "" {
			return f.Product + " not found on PATH; the console needs ≥ " + f.MinVersion, "Install it (" + f.Install + "), then " + rerun
		}
		return f.Product + " " + f.Version + " found; the console needs ≥ " + f.MinVersion, "Run " + f.Update + ", then " + rerun
	case FailRepoNotOnboarded:
		return "This repo isn't on Entire yet", "Run " + f.Onboard + ", then check it with entire repo view --json (" + OnboardDocs + ")"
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
