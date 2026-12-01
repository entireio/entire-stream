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
	FailClaudeExited       FailureKind = "claude_exited"
	FailHostGone           FailureKind = "host_gone"
	FailOffline            FailureKind = "offline" // the server's; the page shows it
	FailNetwork            FailureKind = "network"
	FailPromptUndelivered  FailureKind = "prompt_undelivered" // the page's
	FailLoginExpired       FailureKind = "login_expired"
	FailOtherWindow        FailureKind = "permission_other_window"
	FailPermissionExpired  FailureKind = "permission_expired"
	FailHostConnected      FailureKind = "host_connected"
	FailClaudeVersion      FailureKind = "claude_version" // Version "" when claude is missing
	FailRepoNotOnboarded   FailureKind = "repo_not_onboarded"
	FailCommandUnavailable FailureKind = "command_unavailable"
	FailWebControlOff      FailureKind = "web_control_off" // the page's (409 web_control_off)
	FailOldServer          FailureKind = "old_server"      // local only: never sent
)

// Sent reports whether k goes to the control log (an old server has none).
func (k FailureKind) Sent() bool { return k != FailOldServer }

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
	LastErrorLine string      `json:"lastErrorLine,omitempty"` // the agent's last stderr line, redacted
	Command       string      `json:"command,omitempty"`       // "/config"
	Outcome       string      `json:"outcome,omitempty"`       // "Allowed in terminal" (terminal only)
	Long          bool        `json:"long,omitempty"`          // network: down for over 2 minutes
	Stale         bool        `json:"stale,omitempty"`         // host_connected: that host, on this machine, crashed (entire-api holds the session for it a while)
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
		return f.Agent + " stopped: " + f.LastErrorLine, "Run " + f.ref() + " in " + f.Path + " on " + f.Machine
	case FailHostGone:
		return "Session ended unexpectedly on " + f.Machine, "Run " + f.ref() + " in " + f.Path
	case FailOffline:
		return "Offline · " + f.Machine + ": the session is paused there", "Wake the machine or check its connection; it reconnects by itself"
	case FailNetwork:
		if f.Long {
			return "Reconnecting to Entire… (your session keeps running here)", "Check your connection; nothing is lost, it resumes where it left off"
		}
		return "Reconnecting to Entire… (your session keeps running here)", ""
	case FailPromptUndelivered:
		return "Not delivered", "Resend on entire.com"
	case FailLoginExpired:
		return "Entire login expired. Your session keeps running here, but the web can't see or control it", "Run entire login in any terminal; it resumes by itself"
	case FailOtherWindow:
		return f.Outcome, ""
	case FailPermissionExpired:
		return "Expired: the turn ended before an answer", f.Agent + " will ask again if it still needs it"
	case FailHostConnected:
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
	case FailCommandUnavailable:
		if f.Command == "/resume" {
			return "/resume isn't available here; run " + f.ref() + " instead", ""
		}
		return f.Command + " isn't available here; run it in " + f.Agent + " directly", ""
	case FailWebControlOff:
		return "Web control is off for this session: view only", "Type in the terminal on " + f.Machine + ", or restart with entire stream " + f.Program + " --console (without --no-web)"
	case FailOldServer:
		return "This Entire server doesn't support web control yet; the web can watch but not type", ""
	}
	return "", ""
}

// Values are the failure's non-empty values under the contract's keys.
func (f Failure) Values() map[string]string {
	v := map[string]string{}
	for k, s := range map[string]string{"sessionId": f.Session, "path": f.Path, keyMachine: f.Machine, "version": f.Version,
		"minVersion": f.MinVersion, "command": f.Command, "lastErrorLine": f.LastErrorLine} {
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
