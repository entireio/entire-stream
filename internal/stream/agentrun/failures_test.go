//nolint:goconst // the catalogue's rows, with real values
package agentrun

import (
	"strings"
	"testing"
)

func TestFailureCatalogue(t *testing.T) {
	t.Parallel()
	base := Failure{Agent: "Claude", Product: "Claude Code", Program: "claude", Session: "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f",
		Path: "/home/dev/widgets", Machine: "devbox", MinVersion: "2.1.333", Update: "claude update",
		Install: "curl -fsSL https://claude.ai/install.sh | bash", Onboard: "entire repo mirror add /gh/acme/widgets"}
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
		{with(FailClaudeExited, func(f *Failure) { f.LastErrorLine = "Error: API key revoked" }),
			"Claude stopped: Error: API key revoked", "Run " + ref + " in /home/dev/widgets on devbox"},
		{with(FailHostGone, nil), "Session ended unexpectedly on devbox", "Run " + ref + " in /home/dev/widgets"},
		{with(FailOffline, nil), "Offline · devbox: the session is paused there", "Wake the machine or check its connection; it reconnects by itself"},
		{with(FailNetwork, nil), "Reconnecting to Entire… (your session keeps running here)", ""},
		{with(FailNetwork, func(f *Failure) { f.Long = true }), "Reconnecting to Entire… (your session keeps running here)", "Check your connection; nothing is lost, it resumes where it left off"},
		{with(FailPromptUndelivered, nil), "Not delivered", "Resend on entire.com"},
		{with(FailLoginExpired, nil), "Entire login expired. Your session keeps running here, but the web can't see or control it", "Run entire login in any terminal; it resumes by itself"},
		{with(FailOtherWindow, func(f *Failure) { f.Outcome = "Allowed in terminal" }), "Allowed in terminal", ""},
		{with(FailOtherWindow, func(f *Failure) { f.Outcome = "Denied on web" }), "Denied on web", ""},
		{with(FailPermissionExpired, nil), "Expired: the turn ended before an answer", "Claude will ask again if it still needs it"},
		{with(FailHostConnected, nil), "This session is already running on devbox", "Run " + ref + " there to attach; entire stream list --live shows where"},
		{with(FailHostConnected, func(f *Failure) { f.Stale = true }), "The previous host on devbox stopped; Entire will release the session within a minute. Try again shortly", ""},
		{with(FailClaudeVersion, func(f *Failure) { f.Version = "2.1.300" }), "Claude Code 2.1.300 found; the console needs ≥ 2.1.333", "Run claude update, then rerun entire stream claude --console"},
		{with(FailClaudeVersion, nil), "Claude Code not found on PATH; the console needs ≥ 2.1.333", "Install it (curl -fsSL https://claude.ai/install.sh | bash), then rerun entire stream claude --console"},
		{with(FailRepoNotOnboarded, nil), "This repo isn't on Entire yet", "Run entire repo mirror add /gh/acme/widgets, then check it with entire repo view --json (" + OnboardDocs + ")"},
		{with(FailCommandUnavailable, func(f *Failure) { f.Command = "/config" }), "/config isn't available here; run it in Claude directly", ""},
		{with(FailCommandUnavailable, func(f *Failure) { f.Command = "/resume" }), "/resume isn't available here; run " + ref + " instead", ""},
		{with(FailWebControlOff, nil), "Web control is off for this session: view only", "Type in the terminal on devbox, or restart with entire stream claude --console (without --no-web)"},
		{with(FailOldServer, nil), "This Entire server doesn't support web control yet; the web can watch but not type", ""},
	} {
		what, fix := tt.f.Message()
		if what != tt.what || fix != tt.fix {
			t.Errorf("%s:\n got %q / %q\nwant %q / %q", tt.f.Kind, what, fix, tt.what, tt.fix)
		}
	}
}

// The control log gets the contract's value keys only, never an empty one.
func TestFailureValues(t *testing.T) {
	t.Parallel()
	f := Failure{Kind: FailClaudeExited, Agent: "Claude", Program: "claude", Session: "s1", Path: "/r", Machine: "m",
		MinVersion: "2.1.333", LastErrorLine: "boom", Outcome: "ignored"}
	got := f.Values()
	want := map[string]string{"sessionId": "s1", "path": "/r", "machine": "m", "minVersion": "2.1.333", "lastErrorLine": "boom"}
	if len(got) != len(want) {
		t.Fatalf("values %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("values %v, want %v", got, want)
		}
	}
	if FailOldServer.Sent() || !FailClaudeExited.Sent() {
		t.Fatal("old_server is local only; the catalogue's keys are sent")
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
