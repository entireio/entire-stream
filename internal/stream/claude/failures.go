package claude

import "github.com/entireio/entire-stream/internal/stream/agentrun"

// Claude's own console failures (the wire contract's keys).
const (
	failExited  agentrun.FailureKind = "claude_exited"
	failVersion agentrun.FailureKind = "claude_version" // Version "" when claude is missing
)

// The console's update and install commands, for its failures.
const (
	claudeUpdate  = "claude update"
	claudeInstall = "curl -fsSL https://claude.ai/install.sh | bash"
)

// claudeFailures are Claude's failures for the console's host.
var claudeFailures = agentrun.AgentFailures{Exited: failExited, TooOld: failVersion, Message: failureMessage}

// failureMessage is what happened and the fix, for Claude's own failures.
func failureMessage(f agentrun.Failure) (what, fix string) {
	rerun := "rerun entire stream " + f.Program + " --console"
	switch f.Kind { //nolint:exhaustive // the console's own kinds are its catalogue's
	case failExited:
		what = f.Agent + " stopped"
		if f.LastErrorLine != "" {
			what += ": " + f.LastErrorLine
		}
		return what, "Run " + f.Ref() + " in " + f.Path + " on " + f.Machine
	case failVersion:
		if f.Version == "" {
			return f.Product + " not found on PATH; the console needs ≥ " + f.MinVersion, "Install it (" + claudeInstall + "), then " + rerun
		}
		return f.Product + " " + f.Version + " found; the console needs ≥ " + f.MinVersion, "Run " + claudeUpdate + ", then " + rerun
	}
	return "", ""
}
