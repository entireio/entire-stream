package stream

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/devin"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The arguments the ref tests name.
const resumeArg = "--resume"

// suggestRoot is what a reference to ses_a's subagent suggests.
const suggestRoot = "entire stream opencode:ses_a"

// A UUID root, Claude's or Codex's session ID, and a Codex subagent's
// thread ID.
const (
	uuidRoot  = "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"
	uuidChild = "01a17007-99aa-7952-9f6d-f9d9cd82e9d1"
)

// parseRef reads claude:, pi:, droid:, cursor:, codex: and opencode: references and
// refuses the others.
func TestParseRef(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ ref, agent, id, err string }{
		{ref: "claude:x", agent: claude.Name, id: "x"},
		{ref: "pi:0199ab", agent: pi.Name, id: "0199ab"},
		{ref: "droid:0d1e", agent: droid.Name, id: "0d1e"},
		{ref: "droid:x:agent:a1", err: "entire stream droid:x"},
		{ref: "cursor:11111111-1111-4111-8111-111111111111", agent: cursor.Name, id: "11111111-1111-4111-8111-111111111111"},
		{ref: "codex:01a17007-99aa-7952-9f6d-f9d9cd82e9d0", agent: codex.Name, id: "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"},
		{ref: "codex:x:agent:a1", err: "entire stream codex:x"},
		{ref: "codex:" + uuidRoot + ":agent:" + uuidChild, err: `"codex:` + uuidRoot + ":agent:" + uuidChild + `" is a subagent, which streams with its root session: entire stream codex:` + uuidRoot},
		{ref: uuidRoot + ":agent:" + uuidChild, err: "streams with its root session: entire stream claude:" + uuidRoot + " or entire stream codex:" + uuidRoot},
		{ref: uuidRoot + ":agent:a1", err: "entire stream claude:" + uuidRoot + " or entire stream codex:" + uuidRoot},
		{ref: "devin:snapdragon-layer", agent: devin.Name, id: "snapdragon-layer"},
		{ref: "opencode:ses_a", agent: opencode.Name, id: "ses_a"},
		{ref: "gemini:x", err: "claude:<session-id>, pi:<session-id>, droid:<session-id>, cursor:<session-id>, codex:<session-id>, opencode:<session-id> or devin:<session-id>"},
		{ref: "x", err: "names no agent: use claude:x, pi:x, droid:x, cursor:x, codex:x, opencode:x or devin:x"},
		{ref: "opencode:ses_a:agent:ses_b", err: suggestRoot},
		{ref: "ses_a:agent:ses_b", err: suggestRoot},
		{ref: "x:agent:a1", err: "entire stream claude:x"},
		{ref: "claude:x:agent:a1", err: "entire stream claude:x"},
		{ref: "pi:", err: "missing the session ID"},
		{ref: "gemini:x:agent:y", err: `unknown agent "gemini"`},
		{ref: ":agent:x", err: "missing the session ID"},
		{ref: "claude::agent:x", err: "missing the session ID: use claude:<session-id>"},
		{ref: "ses_a:agent:ses_b:agent:ses_c", err: suggestRoot},
	} {
		agent, id, err := parseRef(tt.ref)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("parseRef(%q) err = %v, want %q", tt.ref, err, tt.err)
			}
			continue
		}
		if err != nil || agent != tt.agent || id != tt.id {
			t.Errorf("parseRef(%q) = %q, %q, %v, want %q, %q", tt.ref, agent, id, err, tt.agent, tt.id)
		}
	}
}

// expandRef makes <agent>:<id> the agent's command resuming that session
// (each agent's package tests that its command takes its ResumeArgs),
// keeping the flags before -- and the agent's
// arguments after it; anything else is left as it is.
func TestExpandRef(t *testing.T) {
	t.Parallel()
	const id = "11111111-1111-4111-8111-111111111111"
	for _, tt := range []struct {
		args, want []string
		err        string
	}{
		{args: []string{"claude:" + id}, want: []string{claude.Name, "--", resumeArg, id}},
		{args: []string{"codex:" + id}, want: []string{codex.Name, "--", "resume", id}},
		{args: []string{"claude:" + id, contextFlagArg, "local", "--", "--model", "opus"}, want: []string{claude.Name, contextFlagArg, "local", "--", resumeArg, id, "--model", "opus"}},
		{args: []string{listCmd, liveArg}, want: []string{listCmd, liveArg}},
		{args: []string{claude.Name, "--", resumeArg, id}, want: []string{claude.Name, "--", resumeArg, id}},
		{args: []string{contextFlagArg, "localhost:8180"}, want: []string{contextFlagArg, "localhost:8180"}},
		{args: nil, want: nil},
		{args: []string{"gemini:" + id}, err: "unknown agent"},
		{args: []string{"claude:" + id + ":agent:a1"}, err: "entire stream claude:" + id},
	} {
		got, err := expandRef(tt.args)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("expandRef(%q) err = %v, want %q", tt.args, err, tt.err)
			}
			continue
		}
		if err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("expandRef(%q) = %q, %v, want %q", tt.args, got, err, tt.want)
		}
	}
}

// entire stream claude:<id> runs claude resuming that session, with the
// arguments after --, and streams it.
func TestRefResumesAndStreamsTheSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "22222222-2222-4222-8222-222222222222"
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" >> "$TRANSCRIPT"`+"\n")
	store := filepath.Join(r.Home, "projects", streamtest.ClaudeProjectDir(repo))
	if err := os.MkdirAll(store, 0o700); err != nil {
		t.Fatal(err)
	}
	line := strings.Replace(streamtest.ClaudeUserLine, `"cwd":"/repo"`, `"cwd":"`+repo+`"`, 1)
	if err := os.WriteFile(filepath.Join(store, id+".jsonl"), []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
	var term streamtest.SyncBuffer
	err = Run(t.Context(), []string{"claude:" + id, "--", "-p", "hi"}, strings.NewReader(""), &term, &term)
	if got, want := r.AgentArgs(t), []string{resumeArg, id, "-p", "hi"}; !slices.Equal(got, want) {
		t.Fatalf("claude ran with %q, want %q (err %v)\n%s", got, want, err, term.String())
	}
	if err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if kinds := in.Stored(id); len(kinds) < 2 || kinds[0] != streamtest.KindOpen || kinds[len(kinds)-1] != streamtest.KindClose {
		t.Fatalf("session %s stored %v, want it opened and closed\n%s", id, kinds, term.String())
	}
}
