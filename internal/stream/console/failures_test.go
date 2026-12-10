package console

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
)

var claudeNames = Names{Agent: "Claude", Product: "Claude Code", Program: "claude"}

const testSession = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"

// The catalogue: each of the six kinds says what happened and its fix.
func TestFailureMessages(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		f         Failure
		what, fix string
	}{
		{Failure{Kind: FailAgentExited, SessionID: testSession, Detail: "Error: rate limited"},
			"Claude exited: Error: rate limited", "Resume it with `entire stream claude:" + testSession + " --console`"},
		{Failure{Kind: FailOffline}, "Can't reach Entire; the session keeps running here", "It reconnects by itself; check your connection"},
		{Failure{Kind: FailLoginExpired}, "login expired: run `entire login`", ""},
		{Failure{Kind: FailLoginExpired, NoLogin: true}, "not logged in to Entire: run `entire login`", ""},
		{Failure{Kind: FailLoginExpired, NotOwner: true}, "Signed in to Entire as a different account: run `entire login` as yourself.", ""},
		{Failure{Kind: FailAgentVersion, Version: "2.0.1", MinVersion: "2.1.0"},
			"Claude Code 2.0.1 is older than 2.1.0, which --console needs", "Update Claude Code, then try again"},
		{Failure{Kind: FailAgentVersion}, "Claude Code isn't on PATH", "Install Claude Code, then try again"},
		{Failure{Kind: FailRepoNotOnboarded}, "This repo isn't on Entire yet", "Onboard it with 'entire repo mirror add /gh/OWNER/REPO', then try again"},
		{Failure{Kind: FailAlreadyRunning, SessionID: testSession, Machine: "mini"},
			"running on mini: reattach there with `entire stream claude:" + testSession + " --console`, or End it from the session's page", ""},
		{Failure{Kind: FailAlreadyRunning, Superseded: true, SessionID: testSession},
			"A newer host took this session over: Claude keeps running here, but Entire no longer shows it.",
			"Reattach to the newer host with `entire stream claude:" + testSession + " --console` on the machine it runs on"},
	} {
		what, fix := tc.f.Message(claudeNames)
		if what != tc.what || fix != tc.fix {
			t.Errorf("%s:\n got %q / %q\nwant %q / %q", tc.f.Kind, what, fix, tc.what, tc.fix)
		}
	}
}

// Values carry only the contract's keys, cut to 1,024 bytes; the local
// detail never goes.
func TestFailureValues(t *testing.T) {
	t.Parallel()
	f := Failure{Kind: FailAgentExited, SessionID: testSession, Machine: strings.Repeat("é", 600), Detail: "secret stderr"}
	v := f.Values()
	if keys := slices.Sorted(maps.Keys(v)); !slices.Equal(keys, []string{"machine", "session_id"}) {
		t.Fatalf("keys %v", keys)
	}
	if len(v["machine"]) != maxValueBytes {
		t.Fatalf("machine cut to %d bytes", len(v["machine"]))
	}
	// Someone else's session: entire-api gets no account.
	data, err := json.Marshal(Failure{Kind: FailLoginExpired, SessionID: testSession, NotOwner: true}.reported())
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"kind":"login_expired","values":{"session_id":"` + testSession + `"}}`; string(data) != want {
		t.Fatalf("reported %s, want %s", data, want)
	}
}

func TestSummarizeRedactsAndCuts(t *testing.T) {
	t.Parallel()
	key := "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	s, truncated, redacted := summarize("aws s3 ls --key " + key)
	if strings.Contains(s, key) || !redacted || truncated {
		t.Fatalf("summarize = %q, truncated %v, redacted %v", s, truncated, redacted)
	}
	s, truncated, _ = summarize(strings.Repeat("x", maxSummaryBytes+10))
	if len(s) != maxSummaryBytes || !truncated {
		t.Fatalf("cut to %d, truncated %v", len(s), truncated)
	}
}
