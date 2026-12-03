//nolint:goconst // the catalogue's rows, with real values
package agentrun

import "testing"

func TestFailureCatalogue(t *testing.T) {
	t.Parallel()
	base := Failure{Agent: "Claude", Product: "Claude Code", Program: "claude", Session: "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f",
		Path: "/home/dev/widgets", Machine: "devbox", MinVersion: "2.1.333", Onboard: "entire repo mirror add /gh/acme/widgets"}
	with := func(k FailureKind, f func(*Failure)) Failure {
		x := base
		x.Kind = k
		if f != nil {
			f(&x)
		}
		return x
	}
	const ref = "entire stream claude:3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	for _, tt := range []struct {
		f         Failure
		what, fix string
	}{
		{with(FailOffline, nil), "Offline · devbox: the session is paused there", "Wake the machine or check its connection; it reconnects by itself"},
		{with(FailLoginExpired, nil), "Entire login expired. Your session keeps running here, but the web can't see or control it", "Run entire login in any terminal; it resumes by itself"},
		{with(FailAlreadyRunning, nil), "This session is already running on devbox", "Run " + ref + " there to attach; entire stream list --live shows where"},
		{with(FailAlreadyRunning, func(f *Failure) { f.Stale = true }), "The previous host on devbox stopped; Entire will release the session within a minute. Try again shortly", ""},
		{with(FailRepoNotOnboarded, nil), "This repo isn't on Entire yet", "Run entire repo mirror add /gh/acme/widgets, then check it with entire repo view --json (" + OnboardDocs + ")"},
	} {
		what, fix := tt.f.Message()
		if what != tt.what || fix != tt.fix {
			t.Errorf("%s:\n got %q / %q\nwant %q / %q", tt.f.Kind, what, fix, tt.what, tt.fix)
		}
	}
}

// testFailures are the tests' agent's own failures, worded as Claude's
// command words them (internal/stream/claude tests its own).
var testFailures = AgentFailures{Exited: "claude_exited", TooOld: "claude_version", Message: func(f Failure) (what, fix string) {
	switch f.Kind { //nolint:exhaustive // the console's own kinds are its catalogue's
	case "claude_exited":
		what = f.Agent + " stopped"
		if f.LastErrorLine != "" {
			what += ": " + f.LastErrorLine
		}
		return what, "Run " + f.Ref() + " in " + f.Path + " on " + f.Machine
	case "claude_version":
		return f.Product + " " + f.Version + " found; the console needs ≥ " + f.MinVersion, ""
	}
	return "", ""
}}
