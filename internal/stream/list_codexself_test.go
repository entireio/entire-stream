package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// listSelf runs list --live --json and gives the sessions it marks self.
func listSelf(t *testing.T) []string {
	t.Helper()
	var out bytes.Buffer
	if err := Run(t.Context(), []string{listArg, liveArg, "--json"}, strings.NewReader(""), &out, io.Discard); err != nil {
		t.Fatalf("list --live: %v\n%s", err, out.String())
	}
	var got struct {
		Sessions []map[string]any `json:"sessions"`
	}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	var self []string
	for _, s := range got.Sessions {
		if s["self"] == true {
			id, ok := s["sessionId"].(string)
			if !ok {
				t.Fatalf("a session without an ID: %s", out.String())
			}
			self = append(self, id)
		}
	}
	slices.Sort(self)
	return self
}

// withCodexAbove makes Codex run above check-edit and list (or not) until
// the test ends.
func withCodexAbove(t *testing.T, above bool) {
	t.Helper()
	agentAncestors = func(context.Context, ...string) map[string]bool { return map[string]bool{agentguide.Codex: above} }
	t.Cleanup(func() { agentAncestors = defaultAgentAncestors })
}

// Codex runs commands where ENTIRE_STREAM_SELF doesn't reach (its
// app-server daemon has no ENTIRE_* variables), but sets CODEX_THREAD_ID
// (and CODEX_SESSION_ID), the session's live ID: while a Codex runs above
// list, the Codex session of that ID the caller's account owns is self;
// another agent's of that ID, or a teammate's, never is; nor is any when no
// Codex runs above (a terminal multiplexer kept the variable).
func TestListLiveSelfFromCodexThread(t *testing.T) {
	mine := liveSession{ID: sMine, Agent: codexAgent, Login: "me", Account: myAccount}
	other := liveSession{ID: "s-other", Agent: claudeAgent, Login: "me", Account: myAccount}
	bobs := liveSession{ID: sBob, Agent: codexAgent, Login: bobLogin, Account: "01BOB"}
	own := liveSession{ID: sOwnSession, Agent: "OpenCode", Login: "me", Account: myAccount}
	dir, _ := editEnv(t, mine, other, bobs, own)
	withCodexAbove(t, true)
	for _, c := range []struct {
		thread, session string
		want            []string
	}{
		{sMine, "", []string{sMine}},
		{"", sMine, []string{sMine}},
		{sMine, sBob, []string{sMine}}, // the thread ID first
		{"s-other", "", nil},           // Claude Code's, not Codex's
		{sBob, "", nil},                // bob's
		{"s-min", "", nil},             // exact IDs only
		{"", "", nil},
	} {
		t.Setenv("CODEX_THREAD_ID", c.thread)
		t.Setenv("CODEX_SESSION_ID", c.session)
		if self := listSelf(t); !slices.Equal(self, c.want) {
			t.Errorf("CODEX_THREAD_ID %q, CODEX_SESSION_ID %q: self %q, want %q", c.thread, c.session, self, c.want)
		}
	}
	t.Setenv("CODEX_THREAD_ID", sMine)
	withCodexAbove(t, false)
	if self := listSelf(t); self != nil {
		t.Errorf("no Codex above: self %q", self)
	}
	// Beside what ENTIRE_STREAM_SELF marks (an agent Codex started has
	// both its own session and Codex's).
	withCodexAbove(t, true)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	cl := livestream.NewClient(livestream.Config{StateDir: filepath.Join(repo, agentrun.StreamsDir), Holder: "entire stream opencode"})
	t.Cleanup(cl.Close)
	if err := cl.Claim(sOwnSession); err != nil {
		t.Fatal(err)
	}
	t.Setenv(agentrun.SelfEnv, livestream.RunID()+":"+repo)
	if self := listSelf(t); !slices.Equal(self, []string{sMine, sOwnSession}) {
		t.Errorf("with ENTIRE_STREAM_SELF: self %q", self)
	}
}

// A Codex sub-agent's commands carry its own thread ID: list --live marks
// the session that spawned it (its rollout in CODEX_HOME says which) self.
func TestListLiveSelfFromACodexSubagent(t *testing.T) {
	const (
		top = "01a17007-0000-7000-8000-0000000000d1"
		sub = "01a17007-0000-7000-8000-0000000000d2"
	)
	dir, _ := editEnv(t, liveSession{ID: top, Agent: codexAgent, Login: "me", Account: myAccount})
	withCodexAbove(t, true)
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	for id, src := range map[string]string{top: `"cli"`, sub: `{"subagent":{"thread_spawn":{"parent_thread_id":"` + top + `"}}}`} {
		codexRollout(t, home, id, dir, src)
	}
	t.Setenv("CODEX_THREAD_ID", sub)
	if self := listSelf(t); !slices.Equal(self, []string{top}) {
		t.Errorf("self %q, want the sub-agent's parent", self)
	}
}

// Sessions of the list tests.
const (
	sMine       = "s-mine"
	sOwnSession = "s-own"
	bobLogin    = "bob"
	sBob        = "s-bob"
	listArg     = "list"
)
