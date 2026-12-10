package console

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/entireio/cli/redact"

	"github.com/entireio/entire-stream/internal/livestream"
)

// FailureKind keys the failure catalogue: a failure event's kind and
// host/state's last_error.kind. The contract has exactly these six. The
// agent's two keep entire-api's wire values, claude_exited and
// claude_version; what the console says comes from Names.
type FailureKind string

const (
	FailAgentExited      FailureKind = "claude_exited"
	FailOffline          FailureKind = "offline"
	FailLoginExpired     FailureKind = "login_expired" // also no login (NoLogin) and someone else's (NotOwner)
	FailAgentVersion     FailureKind = "claude_version"
	FailRepoNotOnboarded FailureKind = "repo_not_onboarded"
	FailAlreadyRunning   FailureKind = "already_running"
)

// Names are the agent's names in what the console says.
type Names struct {
	Agent   string // "Claude"
	Product string // "Claude Code"
	Program string // "claude": entire stream claude:<id>
}

// Failure is a failure of the catalogue with its values. Message is what a
// terminal prints; Values what entire-api gets.
type Failure struct {
	Kind       FailureKind `json:"kind"`
	SessionID  string      `json:"session_id,omitempty"`
	Path       string      `json:"path,omitempty"`
	Machine    string      `json:"machine,omitempty"`
	Version    string      `json:"version,omitempty"`
	MinVersion string      `json:"min_version,omitempty"`
	// NoLogin is login_expired without a login at all (never logged in, or
	// logged out), not one that expired.
	NoLogin bool `json:"no_login,omitempty"`
	// NotOwner is login_expired for a session of another account: entire-api
	// refused it (not_owner). The account is never shown or sent.
	NotOwner bool `json:"not_owner,omitempty"`
	// Detail is claude_exited's last stderr line, redacted: the terminal's
	// and the local log's only, never sent to entire-api.
	Detail string `json:"detail,omitempty"`
	// Superseded is already_running for this host: a newer host took the
	// session over.
	Superseded bool `json:"superseded,omitempty"`
}

// maxValueBytes bounds a failure value (the contract's 1,024 bytes).
const maxValueBytes = 1024

// Values are the failure's non-empty values under the contract's keys,
// redacted (all but the session's ID) as everything sent is (redactText).
func (f Failure) Values() map[string]string {
	v := map[string]string{}
	for k, s := range map[string]string{"session_id": f.SessionID, "path": f.Path, "machine": f.Machine,
		"version": f.Version, "min_version": f.MinVersion} {
		if k != "session_id" {
			s, _ = redactText(s)
		}
		if s != "" {
			v[k] = cutBytes(s, maxValueBytes)
		}
	}
	return v
}

// maxLastErrorBytes bounds host/state's last_error, its JSON as sent (the
// contract's 4 KiB): entire-api refuses a state over it (400
// invalid_body).
const maxLastErrorBytes = 4 << 10

// cutMark ends a value cut to fit.
const cutMark = "…"

// reported is f as entire-api gets it, a failure event's body and
// host/state's last_error: its values, the longest cut (at a UTF-8
// boundary, marked) until its JSON fits maxLastErrorBytes. A byte cut may
// be six as sent (encoding/json's \u003c), so each step cuts at least a
// sixth of what is over.
func (f Failure) reported() *livestream.HostFailure {
	out := &livestream.HostFailure{Kind: string(f.Kind), Values: f.Values()}
	cut := map[string]bool{}
	for {
		data, err := json.Marshal(out)
		over := len(data) - maxLastErrorBytes
		if err != nil || over <= 0 || len(out.Values) == 0 {
			return out
		}
		keys := slices.Sorted(maps.Keys(out.Values))
		k := slices.MaxFunc(keys, func(a, b string) int { return len(out.Values[a]) - len(out.Values[b]) })
		v, n := out.Values[k], (over+5)/6
		if cut[k] {
			v = strings.TrimSuffix(v, cutMark)
		} else {
			n += len(cutMark)
		}
		if v == "" {
			return out // nothing left to cut: never so within the values' bounds
		}
		out.Values[k], cut[k] = cutBytes(v, max(len(v)-n, 0))+cutMark, true
	}
}

// Message is what happened and the fix ("" when there is nothing more to
// do), in n's names.
func (f Failure) Message(n Names) (what, fix string) {
	reattach := "`entire stream " + n.Program + ":" + f.SessionID + " --console`"
	switch f.Kind {
	case FailAgentExited:
		what = n.Agent + " exited"
		if f.Detail != "" {
			what += ": " + f.Detail
		}
		return what, "Resume it with `entire stream " + n.Program + ":" + f.SessionID + " --console`"
	case FailOffline:
		return "Can't reach Entire; the session keeps running here", "It reconnects by itself; check your connection"
	case FailLoginExpired:
		switch {
		case f.NotOwner:
			return "Signed in to Entire as a different account: run `entire login` as yourself.", ""
		case f.NoLogin:
			return "not logged in to Entire: run `entire login`", ""
		}
		return "login expired: run `entire login`", ""
	case FailAgentVersion:
		if f.Version == "" {
			return n.Product + " isn't on PATH", "Install " + n.Product + ", then try again"
		}
		return n.Product + " " + f.Version + " is older than " + f.MinVersion + ", which --console needs", "Update " + n.Product + ", then try again"
	case FailRepoNotOnboarded:
		return "This repo isn't on Entire yet", "Onboard it with 'entire repo mirror add /gh/OWNER/REPO', then try again"
	case FailAlreadyRunning:
		if f.Superseded {
			return "A newer host took this session over: " + n.Agent + " keeps running here, but Entire no longer shows it.",
				"Reattach to the newer host with " + reattach + " on the machine it runs on"
		}
		return "running on " + f.Machine + ": reattach there with " + reattach + ", or End it from the session's page", ""
	}
	return string(f.Kind), ""
}

// maxSummaryBytes bounds a permission summary (the contract's 16 KiB).
const maxSummaryBytes = 16 << 10

// redactText is s with secrets replaced, and whether anything was: the
// one redaction of every text the host sends to entire-api (permission
// summaries, task commands, subagent descriptions and types, failure
// values, the machine's name, the agent's version and model) and of the
// agent's last stderr line. It redacts as the session's transcript stream
// does (redact.JSONLBytes, in the same process): the CLI's built-in rules
// and the repo's redaction settings, once ConfigureRedaction applied them.
// When the scanners degraded (goredact failing, with betterleaks turned
// off: redact.ErrScannerDegraded, on which the transcript stream stops),
// nothing of s is sent: the whole text is the placeholder.
func redactText(s string) (string, bool) {
	r := redact.String(s)
	if _, err := redact.JSONLBytes(nil); errors.Is(err, redact.ErrScannerDegraded) && s != "" {
		return redactedText, true
	}
	return r, r != s
}

// redactedText is the redact package's placeholder for a secret.
const redactedText = "REDACTED"

// summarize redacts and cuts a permission summary.
func summarize(s string) (summary string, truncated, redacted bool) {
	summary, redacted = redactText(s)
	if len(summary) > maxSummaryBytes {
		summary, truncated = cutBytes(summary, maxSummaryBytes), true
	}
	return strings.TrimSpace(summary), truncated, redacted
}

// cutBytes is s cut to at most n bytes, at a UTF-8 boundary.
func cutBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
