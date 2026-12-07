package console

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// What the registration before the agent starts makes of each answer.
func TestFirstRegister(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		err        error
		registered bool
		refusal    FailureKind // "" when none
		machine    string
		fails      bool
	}{
		{"accepted", nil, true, "", "", false},
		{"the session isn't open yet", &livestream.HostError{StatusCode: 404, Code: livestream.CodeNoLiveSession}, false, "", "", false},
		{"another host online", &livestream.HostError{StatusCode: 409, Code: livestream.CodeAlreadyRunning, Machine: testOther}, false, FailAlreadyRunning, testOther, false},
		{"another host, machine unsaid", &livestream.HostError{StatusCode: 409, Code: livestream.CodeAlreadyRunning}, false, FailAlreadyRunning, "another machine", false},
		{"someone else's session", &livestream.HostError{StatusCode: 403, Code: livestream.CodeNotOwner}, false, FailLoginExpired, "", false},
		{"no console routes", livestream.ErrConsoleUnsupported, false, "", "", true},
		{"the repo in another region", livestream.ErrRepoElsewhere, false, "", "", true},
		{"anything else", errors.New("send request: connection refused"), false, "", "", true},
	} {
		api := &fakeAPI{err: map[string]error{testRegister: tc.err}}
		registered, f, err := firstRegister(t.Context(), api, testSession, livestream.HostRegister{HostID: testHostID, Machine: testMachine})
		switch {
		case registered != tc.registered || (err != nil) != tc.fails:
			t.Errorf("%s: registered %v, err %v", tc.name, registered, err)
		case tc.refusal == "" && f != nil, tc.refusal != "" && (f == nil || f.Kind != tc.refusal || f.Machine != tc.machine):
			t.Errorf("%s: refusal %+v, want %s on %q", tc.name, f, tc.refusal, tc.machine)
		}
	}
}

// A refusal before the agent starts says what to do, naming no account and
// quoting no server text.
func TestFirstRegisterSaysPlainly(t *testing.T) {
	t.Parallel()
	register := func(err error) (*Failure, error) {
		api := &fakeAPI{err: map[string]error{testRegister: err}}
		_, f, err := firstRegister(t.Context(), api, testSession, livestream.HostRegister{HostID: testHostID, Machine: testMachine})
		return f, err
	}
	f, err := register(&livestream.HostError{StatusCode: 403, Code: livestream.CodeNotOwner, Message: "owned by acct_123"})
	if f == nil || err != nil {
		t.Fatalf("someone else's session: %+v, %v", f, err)
	}
	if what, _ := f.Message(claudeNames); what != "Signed in to Entire as a different account: run `entire login` as yourself." {
		t.Errorf("someone else's session: %q", what)
	}
	if data, err := json.Marshal(f); err != nil || strings.Contains(string(data), "acct_123") {
		t.Errorf("someone else's session, to the terminal: %s %v", data, err)
	}
	if _, err := register(&livestream.HostError{StatusCode: 403, Message: "forbidden"}); err == nil ||
		err.Error() != "your account can't push to this repo, so Entire refused this session: ask its owner for push access" {
		t.Errorf("no push access: %v", err)
	}
	if _, err := register(fmt.Errorf("register the console's host: %w (server answered 404)", livestream.ErrConsoleUnsupported)); err == nil ||
		err.Error() != "--console needs a newer Entire server; stream without --console until it has one" {
		t.Errorf("no console routes: %v", err)
	}
	if _, err := register(fmt.Errorf("register the console's host: %w: server answered 404", livestream.ErrRepoElsewhere)); err == nil ||
		!strings.HasPrefix(err.Error(), "This repository is served from another Entire region") || errors.Is(err, errNoConsole) {
		t.Errorf("the repo in another region: %v", err)
	}
}

// The repo in another region: the fix names the overrides set, else the
// login's context and the entire CLI.
func TestOtherRegionSaysTheFix(t *testing.T) {
	t.Parallel()
	const what = "This repository is served from another Entire region, not by the Entire server --console reached: "
	for _, tc := range []struct {
		api, repoID bool
		want        string
	}{
		{false, false, what + "check that your Entire login is for the repo's region (`entire login`; `--context NAME` or ENTIRE_CONTEXT picks the login), " +
			"and update the entire CLI so that `entire repo view --json` names the repo's region, then try again"},
		{true, false, what + "ENTIRE_STREAM_API is set: unset it, or set it to the repo's region, then try again"},
		{false, true, what + "ENTIRE_STREAM_REPO_ID is set: unset it, or set it to this repo's ID, then try again"},
		{true, true, what + "ENTIRE_STREAM_API and ENTIRE_STREAM_REPO_ID are set: unset them, or set them to the repo's region and ID, then try again"},
	} {
		if got := otherRegion(tc.api, tc.repoID).Error(); got != tc.want {
			t.Errorf("api %v, repo ID %v: %q\nwant %q", tc.api, tc.repoID, got, tc.want)
		}
	}
}

// A host's stdin is its start's: it ends when the command closes it before
// a terminal attached; once the command wrote that it attached, the pipe's
// closing is the command leaving, which the pipe no longer acts on.
func TestWatchStartPipe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		input   string
		wantEnd bool
	}{
		{"closed before the attach", "", true},
		{"attached, then closed", string(attachedByte), false},
	} {
		signals := make(chan os.Signal, 1)
		watchStartPipe(strings.NewReader(tc.input), signals)
		select {
		case sig := <-signals:
			if !tc.wantEnd || sig.String() == "" {
				t.Errorf("%s: ended the host (%v)", tc.name, sig)
			}
		default:
			if tc.wantEnd {
				t.Errorf("%s: did not end the host", tc.name)
			}
		}
	}
}
