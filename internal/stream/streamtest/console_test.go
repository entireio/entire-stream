//nolint:goconst // the channel's event kinds, as tests expect them
package streamtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

const kindTurnStart = "turn.start"

type testCreds struct{ api string }

func (c testCreds) Token(context.Context) (string, error)          { return "tok", nil }
func (c testCreds) Target(context.Context) (string, string, error) { return c.api, repoID, nil }
func (testCreds) RefreshToken(context.Context) error               { return nil }
func (testCreds) RefreshTarget(context.Context) error              { return nil }

func consoleClient(t *testing.T, api string) *livestream.Client {
	t.Helper()
	c := livestream.NewClient(livestream.Config{Credentials: testCreds{api}, MinBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond})
	t.Cleanup(c.Close)
	return c
}

// The model answers livestream's host calls as Appendix A says: acks once,
// the first resolve wins, a second host is refused with its machine, and
// a host may post only its own kinds.
func TestConsoleModelHostCalls(t *testing.T) {
	t.Parallel()
	con, api := NewConsole(t, ConsoleOptions{})
	c := consoleClient(t, api)
	ctx := t.Context()
	if err := c.PostHostState(ctx, "s1", livestream.HostState{HostID: "H1", Machine: "mbp", Phase: "idle"}); err != nil {
		t.Fatal(err)
	}
	err := c.PostHostState(ctx, "s1", livestream.HostState{HostID: "H2", Machine: "other", Phase: "idle"})
	if he, ok := errors.AsType[*livestream.HostConnectedError](err); !ok || he.Machine != "mbp" {
		t.Fatalf("a second host = %v, want host_connected on mbp", err)
	}
	seq := con.WebPrompt("s1", "hi")
	if err := c.Ack(ctx, "s1", seq); err != nil {
		t.Fatal(err)
	}
	if err := c.Ack(ctx, "s1", seq); err != nil {
		t.Fatalf("a retried ack = %v", err)
	}
	late := con.WebPromptLate("s1", "too late")
	if err := c.Ack(ctx, "s1", late); !errors.Is(err, livestream.ErrUndelivered) {
		t.Fatalf("a late ack = %v", err)
	}
	if _, err := c.OpenPermission(ctx, "s1", "toolu_1", livestream.PermissionOpen{Tool: "Bash", Summary: "ls"}); err != nil {
		t.Fatal(err)
	}
	con.WebAnswer("s1", "toolu_1", "deny", "no")
	st, err := c.ResolvePermission(ctx, "s1", "toolu_1", livestream.PermissionResolve{Decision: "allow", Via: "terminal"})
	if err != nil || st.State != "allowed" || st.WebProposal == nil || st.WebProposal.Decision != "deny" {
		t.Fatalf("resolve = %+v, %v", st, err)
	}
	if st, err := c.ResolvePermission(ctx, "s1", "toolu_1", livestream.PermissionResolve{Expired: "turn_end"}); err != nil || st.State != "allowed" {
		t.Fatalf("a second resolve = %+v, %v; want the first one's state", st, err)
	}
	at := time.Now()
	ids, err := c.PostControlEvents(ctx, "s1", []livestream.ControlEvent{{Key: "k1", Kind: kindTurnStart, At: at, Body: json.RawMessage(`{"turnId":"t1"}`)}})
	if err != nil || len(ids) != 1 {
		t.Fatalf("events = %v, %v", ids, err)
	}
	again, err := c.PostControlEvents(ctx, "s1", []livestream.ControlEvent{{Key: "k1", Kind: kindTurnStart, At: at, Body: json.RawMessage(`{"turnId":"t1"}`)}})
	if err != nil || fmt.Sprint(again) != fmt.Sprint(ids) {
		t.Fatalf("a retried key = %v, %v; want %v", again, err, ids)
	}
	for _, bad := range []livestream.ControlEvent{
		{Key: "k2", Kind: "prompt.sent", At: at, Body: json.RawMessage(`{"via":"web"}`)},
		{Key: "k3", Kind: "host.online", At: at, Body: json.RawMessage(`{}`)},
		{Key: "k4", Kind: "failure", At: at, Body: json.RawMessage(`{"kind":"claude_exited","values":{"token":"x"}}`)},
		{Key: "k 5", Kind: kindTurnStart, At: at, Body: json.RawMessage(`{}`)},
	} {
		if _, err := c.PostControlEvents(ctx, "s1", []livestream.ControlEvent{bad}); !errors.Is(err, livestream.ErrInvalidEvent) {
			t.Errorf("%s %s = %v, want invalid_event", bad.Kind, bad.Body, err)
		}
	}
	want := "[host.online prompt.sent prompt.undelivered permission.requested permission.proposed permission.answered turn.start]"
	if got := fmt.Sprint(con.Events("s1")); got != want {
		t.Fatalf("control log %s\nwant        %s", got, want)
	}
	if got := string(con.EventBody("s1", "permission.answered")); got != `{"decision":"allow","reason":"","requestId":"toolu_1","tool":"Bash","via":"terminal"}` {
		t.Fatalf("permission.answered %s", got)
	}
}

// The channel gives a snapshot of the pending prompts, then the web's
// commands; a reconnect with Last-Event-ID replays the commands logged
// after it.
func TestConsoleModelChannel(t *testing.T) {
	t.Parallel()
	con, api := NewConsole(t, ConsoleOptions{})
	c := consoleClient(t, api)
	seq := con.WebPrompt("s1", "first")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cmds := make(chan livestream.ConsoleCommand, 16)
	done := make(chan error, 1)
	go func() {
		done <- c.HostChannel(ctx, "s1", "H1", func(cmd livestream.ConsoleCommand) { cmds <- cmd }, func(error) {})
	}()
	snap := <-cmds
	if snap.Kind != "snapshot" || len(snap.Snapshot.Inbox) != 1 || snap.Snapshot.Inbox[0].Seq != seq || snap.Snapshot.Turn == nil {
		t.Fatalf("first command %+v", snap)
	}
	con.WebInterrupt("s1", "t1")
	if cmd := <-cmds; cmd.Kind != "interrupt" || cmd.TurnID != "t1" || cmd.EventID == 0 {
		t.Fatalf("interrupt %+v", cmd)
	}
	WaitFor(t, "the channel to be registered", func() bool { return con.Connected("s1") })
	con.Drop("s1")
	if cmd := <-cmds; cmd.Kind != "snapshot" {
		t.Fatalf("after a drop %+v, want a snapshot", cmd)
	}
	if got := con.LastEventIDs("s1"); len(got) != 2 || got[0] != "" || got[1] == "" {
		t.Fatalf("Last-Event-IDs %q", got)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// An old server has no console routes: the channel is ErrConsoleUnsupported.
func TestConsoleModelOldServer(t *testing.T) {
	t.Parallel()
	_, api := NewConsole(t, ConsoleOptions{Old: true})
	c := consoleClient(t, api)
	err := c.HostChannel(t.Context(), "s1", "H1", func(livestream.ConsoleCommand) {}, func(error) {})
	if !errors.Is(err, livestream.ErrConsoleUnsupported) {
		t.Fatalf("HostChannel on an old server = %v", err)
	}
}

// A body that breaks a route's schema is huma's 422; a missing field is
// the handler's 400 invalid_body. Both use the compact error format.
func TestConsoleModelRefusesBadBodies(t *testing.T) {
	t.Parallel()
	_, api := NewConsole(t, ConsoleOptions{})
	for body, want := range map[string]int{`{"hostId":`: http.StatusUnprocessableEntity, `{"hostId":"H"}`: http.StatusBadRequest} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, api+"/api/v0/repos/R/stream/sessions/s1/host/state", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var e struct {
			Error string `json:"error"`
		}
		err = json.NewDecoder(res.Body).Decode(&e)
		_ = res.Body.Close()
		if res.StatusCode != want || err != nil || e.Error == "" {
			t.Errorf("%s: %d (%v), want %d with a compact error", body, res.StatusCode, err, want)
		}
	}
}

// A web end posted while the host's channel was down is replayed when it
// reconnects, though the host had seen no command before.
func TestConsoleModelReplaysAfterADrop(t *testing.T) {
	t.Parallel()
	con, api := NewConsole(t, ConsoleOptions{})
	c := consoleClient(t, api)
	con.WebPrompt("s1", "first") // a control log that isn't empty
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cmds := make(chan livestream.ConsoleCommand, 16)
	done := make(chan error, 1)
	go func() {
		done <- c.HostChannel(ctx, "s1", "H1", func(cmd livestream.ConsoleCommand) { cmds <- cmd }, func(error) {})
	}()
	if cmd := <-cmds; cmd.Kind != "snapshot" {
		t.Fatalf("first %+v", cmd)
	}
	con.SetDown(true)
	con.Drop("s1")
	con.WebEnd("s1") // logged while no channel is open
	con.SetDown(false)
	for ended := false; !ended; {
		select {
		case cmd := <-cmds:
			ended = cmd.Kind == "end"
		case <-time.After(10 * time.Second):
			t.Fatal("the end posted during the drop was never replayed")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A channel opened without host_id breaks the route's schema: huma's 422.
func TestConsoleModelChannelNeedsAHostID(t *testing.T) {
	t.Parallel()
	_, api := NewConsole(t, ConsoleOptions{})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, api+"/api/v0/repos/R/stream/sessions/s1/host/channel", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status %d, want 422", res.StatusCode)
	}
}
