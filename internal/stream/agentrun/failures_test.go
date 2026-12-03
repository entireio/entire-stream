//nolint:goconst // the catalogue's rows, with real values
package agentrun

import (
	"strings"
	"testing"
)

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
		// The agent's own kinds are its command's to word.
		{with(testFailures.Exited, func(f *Failure) { f.LastErrorLine = "boom"; f.Explain = testFailures.Message }), "Claude stopped: boom", "Run " + ref + " in /home/dev/widgets on devbox"},
		{with(testFailures.Exited, nil), "", ""},
		{with(FailRepoNotOnboarded, nil), "This repo isn't on Entire yet", "Run entire repo mirror add /gh/acme/widgets, then check it with entire repo view --json (" + OnboardDocs + ")"},
	} {
		what, fix := tt.f.Message()
		if what != tt.what || fix != tt.fix {
			t.Errorf("%s:\n got %q / %q\nwant %q / %q", tt.f.Kind, what, fix, tt.what, tt.fix)
		}
	}
}

// The control log gets the contract's value keys only, never an empty one,
// and never the agent's stderr.
func TestFailureValues(t *testing.T) {
	t.Parallel()
	f := Failure{Kind: testFailures.Exited, Agent: "Claude", Program: "claude", Session: "s1", Path: "/r", Machine: "m",
		MinVersion: "2.1.333", LastErrorLine: "boom"}
	got := f.Values()
	want := map[string]string{"sessionId": "s1", "path": "/r", "machine": "m", "minVersion": "2.1.333"}
	if len(got) != len(want) {
		t.Fatalf("values %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("values %v, want %v", got, want)
		}
	}
}

// The agent's line is redacted before it is shown or sent.
func TestRedactLine(t *testing.T) {
	t.Parallel()
	got, redacted := RedactLine("Error: bad key sk-ant-api03-" + strings.Repeat("A", 90))
	if !redacted || strings.Contains(got, "sk-ant-api03-AAAA") {
		t.Fatalf("RedactLine = %q, %v", got, redacted)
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
