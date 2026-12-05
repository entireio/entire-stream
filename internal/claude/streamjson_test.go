//nolint:goconst // the tests' literal inputs and outputs, as written
package claude

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestStreamReaderParse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		line string
		want []Output
	}{
		{"init reports the version, mode and model",
			`{"type":"system","subtype":"init","claude_code_version":"2.1.3","permissionMode":"auto","model":"opus","session_id":"s1"}`,
			[]Output{{Kind: OutInit, Init: Init{Version: "2.1.3", PermissionMode: "auto", Model: "opus", SessionID: "s1"}}}},
		{"an assistant text",
			`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hi"}]},"parent_tool_use_id":null}`,
			[]Output{{Kind: OutMessage, Message: Message{Role: "assistant", Blocks: []Block{{Kind: BlockText, Text: "hi"}}}}}},
		{"a subagent's tool call",
			`{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"tu2","name":"Read","input":{"file_path":"a.go"}}]},"parent_tool_use_id":"tu1"}`,
			[]Output{{Kind: OutMessage, Message: Message{Role: "assistant", Parent: "tu1",
				Blocks: []Block{{Kind: BlockToolUse, Tool: "Read", ToolUseID: "tu2", Input: json.RawMessage(`{"file_path":"a.go"}`)}}}}}},
		{"a permission request, summarized by its command",
			`{"type":"control_request","request_id":"r1","request":{"subtype":"can_use_tool","tool_name":"Bash","input":{"command":"git push"},"tool_use_id":"tu3"}}`,
			[]Output{{Kind: OutPermission, Permission: Permission{RequestID: "r1", Tool: "Bash", Summary: "git push", ToolUseID: "tu3",
				Input: json.RawMessage(`{"command":"git push"}`)}}}},
		{"a completed turn",
			`{"type":"result","subtype":"success","terminal_reason":"completed"}`,
			[]Output{{Kind: OutResult, Result: Result{Reason: "completed", Detail: "completed"}}}},
		{"an interrupted turn",
			`{"type":"result","subtype":"error_during_execution","terminal_reason":"aborted_tools"}`,
			[]Output{{Kind: OutResult, Result: Result{Reason: "interrupted", Detail: "aborted_tools"}}}},
		{"a failed turn",
			`{"type":"result","subtype":"error_max_turns"}`,
			[]Output{{Kind: OutResult, Result: Result{Reason: "failed", Detail: "error_max_turns"}}}},
		{"a slash command's own reply",
			`{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"<local-command-stdout>Total cost: $0</local-command-stdout>"}]},"local_command_run":{"command":"cost"}}`,
			[]Output{{Kind: OutLocal, Text: "Total cost: $0"}}},
		{"a local reply keeps its arrows and generics",
			`{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"<local-command-stdout>a -> b, Vec<String>, x < y > z</local-command-stdout>"}]},"local_command_run":{"command":"cost"}}`,
			[]Output{{Kind: OutLocal, Text: "a -> b, Vec<String>, x < y > z"}}},
		{"background tasks",
			`{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"b1","task_type":"local_bash","description":"npm run dev"}]}`,
			[]Output{{Kind: OutTasks, Tasks: []Task{{ID: "b1", Kind: "local_bash", Description: "npm run dev"}}}}},
		{"an unknown line", `{"type":"stream_event"}`, nil},
		{"not JSON", `{"type":`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var r streamReader
			if got := r.parse([]byte(tc.line)); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("parse = %#v\nwant %#v", got, tc.want)
			}
		})
	}
}

// A subagent is running from its task_started until its task_notification,
// and its permission requests name it.
func TestStreamReaderSubagents(t *testing.T) {
	t.Parallel()
	var r streamReader
	started := r.parse([]byte(`{"type":"system","subtype":"task_started","task_type":"local_agent","task_id":"a1","tool_use_id":"tu1","description":"review","subagent_type":"general-purpose"}`))
	want := []Subagent{{ID: "a1", Description: "review", Type: "general-purpose", ToolUseID: "tu1"}}
	if len(started) != 1 || !reflect.DeepEqual(started[0].Subagents, want) {
		t.Fatalf("task_started = %#v", started)
	}
	ask := r.parse([]byte(`{"type":"control_request","request_id":"r2","request":{"subtype":"can_use_tool","tool_name":"Edit","input":{"file_path":"x"},"agent_id":"a1"}}`))
	if ask[0].Permission.Subagent != "review" || ask[0].Permission.SubagentID != "a1" {
		t.Fatalf("permission = %#v", ask[0].Permission)
	}
	done := r.parse([]byte(`{"type":"system","subtype":"task_notification","task_id":"a1"}`))
	if len(done) != 1 || len(done[0].Subagents) != 0 {
		t.Fatalf("task_notification = %#v", done)
	}
}

// /compact's turn may give earlier slash commands' replies again (the
// compaction keeps them) before its own reply: those already shown are
// said once. The SDK's compact_boundary line starts the compaction; until
// the turn's result, a local reply already shown is held back, and said
// only when it is the turn's last (/compact's own reply, as before). A
// line with a uuid already given is a replay anywhere. Replies outside a
// compaction are always said, the same text too.
func TestStreamReaderSkipsLocalRepliesACompactionReplays(t *testing.T) {
	t.Parallel()
	local := func(uuid, command, text string) string {
		return `{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"<local-command-stdout>` +
			text + `</local-command-stdout>"}]},"local_command_run":{"command":"` + command + `"},"uuid":"` + uuid + `","session_id":"s1"}`
	}
	const (
		initLine = `{"type":"system","subtype":"init","session_id":"s1"}`
		done     = `{"type":"result","subtype":"success","terminal_reason":"completed"}`
		boundary = `{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"manual","pre_tokens":1200},"session_id":"s1"}`
	)
	var r streamReader
	said := func(lines ...string) []string {
		var out []string
		for _, l := range lines {
			for _, o := range r.parse([]byte(l)) {
				if o.Kind == OutLocal {
					out = append(out, o.Text)
				}
			}
		}
		return out
	}
	check := func(what string, got []string, want ...string) {
		t.Helper()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s said %q, want %q", what, got, want)
		}
	}
	check("/model sonnet", said(initLine, local("u1", "model", "Set model to Sonnet"), done), "Set model to Sonnet")
	check("/model haiku", said(initLine, local("u2", "model", "Set model to Haiku"), done), "Set model to Haiku")
	check("/compact", said(initLine, boundary,
		local("u3", "model", "Set model to Sonnet"), // the compaction's copy, a new uuid
		local("u2", "model", "Set model to Haiku"),  // the same line again
		local("u4", "compact", "Compacted"), done), "Compacted")
	check("/model sonnet again", said(initLine, local("u5", "model", "Set model to Sonnet"), done), "Set model to Sonnet")
	check("/compact again", said(initLine, boundary,
		local("u6", "model", "Set model to Sonnet"),
		local("u7", "compact", "Compacted"), done), "Compacted")
	check("a replayed line", said(local("u1", "model", "Set model to Sonnet")))
}
