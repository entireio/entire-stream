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
		{"ExitPlanMode's request, summarized by its whole plan, not its JSON",
			`{"type":"control_request","request_id":"r2","request":{"subtype":"can_use_tool","tool_name":"ExitPlanMode","input":{"plan":"\n# Plan: add hello.txt\n\n1. Write it\n2. Check it\n","planFilePath":"/home/u/.claude/plans/p.md"},"tool_use_id":"tu4"}}`,
			[]Output{{Kind: OutPermission, Permission: Permission{RequestID: "r2", Tool: "ExitPlanMode", Summary: "# Plan: add hello.txt\n\n1. Write it\n2. Check it", ToolUseID: "tu4",
				Input: json.RawMessage(`{"plan":"\n# Plan: add hello.txt\n\n1. Write it\n2. Check it\n","planFilePath":"/home/u/.claude/plans/p.md"}`)}}}},
		{"a one-line plan",
			`{"type":"control_request","request_id":"r3","request":{"subtype":"can_use_tool","tool_name":"ExitPlanMode","input":{"plan":"Just do it"},"tool_use_id":"tu5"}}`,
			[]Output{{Kind: OutPermission, Permission: Permission{RequestID: "r3", Tool: "ExitPlanMode", Summary: "Just do it", ToolUseID: "tu5",
				Input: json.RawMessage(`{"plan":"Just do it"}`)}}}},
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

// A slash command's replies, as the console says them: /compact's turn
// may give earlier commands' replies again (the compaction keeps them,
// seen live: /model's), in any order around its own reply and its
// compact_boundary; those it repeats aren't said again, its own reply
// always is, at once. Only replies (local_command_run) are deduplicated: a
// <synthetic> notice is always said. A repeated reply outside a /compact
// turn (the same /model again, an automatic compaction) is said, by the
// turn's result at the latest, or when Claude's output ends.
func TestStreamReaderSaysLocalRepliesOnce(t *testing.T) {
	t.Parallel()
	local := func(uuid, command, text string) string {
		return `{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"<local-command-stdout>` +
			text + `</local-command-stdout>"}]},"local_command_run":{"command":"` + command + `"},"uuid":"` + uuid + `","session_id":"s1"}`
	}
	notice := func(uuid, text string) string {
		return `{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"` + text + `"}]},"uuid":"` + uuid + `"}`
	}
	boundary := func(trigger string) string {
		return `{"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"` + trigger + `","pre_tokens":1200},"session_id":"s1"}`
	}
	const (
		initLine = `{"type":"system","subtype":"init","session_id":"s1"}`
		done     = `{"type":"result","subtype":"success","terminal_reason":"completed"}`
	)
	// history is the replies of /model sonnet and /model haiku, said.
	history := func(t *testing.T, r *streamReader) {
		t.Helper()
		for _, l := range []string{initLine, local("u1", "model", "Set model to Sonnet"), done,
			initLine, local("u2", "model", "Set model to Haiku"), done} {
			r.parse([]byte(l))
		}
	}
	said := func(r *streamReader, lines ...string) []string {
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
	for _, tc := range []struct {
		name  string
		lines []string
		want  []string
	}{
		{"/compact: boundary, the replays, its reply", []string{initLine, boundary("manual"),
			local("u3", "model", "Set model to Sonnet"), local("u2", "model", "Set model to Haiku"), local("u4", "compact", "Compacted"), done},
			[]string{"Compacted"}},
		{"/compact: its reply first", []string{initLine, local("u4", "compact", "Compacted"),
			local("u3", "model", "Set model to Sonnet"), local("u5", "model", "Set model to Haiku"), done},
			[]string{"Compacted"}},
		{"/compact: the replays before anything says it compacts", []string{initLine,
			local("u3", "model", "Set model to Sonnet"), local("u5", "model", "Set model to Haiku"), boundary("manual"), local("u4", "compact", "Compacted"), done},
			[]string{"Compacted"}},
		{"/compact twice says Compacted twice", []string{initLine, boundary("manual"), local("u4", "compact", "Compacted"), done,
			initLine, boundary("manual"), local("u6", "model", "Set model to Sonnet"), local("u7", "compact", "Compacted"), done},
			[]string{"Compacted", "Compacted"}},
		{"the same /model again", []string{initLine, local("u3", "model", "Set model to Sonnet"), done},
			[]string{"Set model to Sonnet"}},
		{"an automatic compaction in a prompt's turn", []string{initLine, boundary("auto"), local("u3", "model", "Set model to Haiku"),
			notice("n1", "API Error: overloaded"), notice("n2", "API Error: overloaded"), done},
			[]string{"Set model to Haiku", "API Error: overloaded", "API Error: overloaded"}},
		{"/compact with arguments", []string{initLine, local("u3", "model", "Set model to Sonnet"), local("u4", "compact focus on tests", "Compacted"), done},
			[]string{"Compacted"}},
		{"/compact named with its slash", []string{initLine, local("u4", "/compact", "Compacted"), local("u3", "model", "Set model to Sonnet"), done},
			[]string{"Compacted"}},
		{"a held reply before an interrupted turn's result", []string{initLine, local("u3", "model", "Set model to Sonnet"),
			`{"type":"result","subtype":"error_during_execution","terminal_reason":"aborted_tools"}`},
			[]string{"Set model to Sonnet"}},
		{"a held reply before a failed turn's result", []string{initLine, local("u3", "model", "Set model to Sonnet"),
			`{"type":"result","subtype":"error_max_turns"}`},
			[]string{"Set model to Sonnet"}},
		{"a repeated reply as Claude's output ends", []string{initLine, local("u3", "model", "Set model to Sonnet")},
			[]string{"Set model to Sonnet"}},
		{"a uuid already given", []string{local("u1", "model", "Set model to Sonnet"), done}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var r streamReader
			history(t, &r)
			got := said(&r, tc.lines...)
			for _, o := range r.flush() {
				got = append(got, o.Text)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("said %q, want %q", got, tc.want)
			}
		})
	}
}

// A tool line is one line: a plan's first line, without a Markdown
// heading's marks (only those: "#123" stays), and how many lines follow.
func TestToolSummaryOfAPlan(t *testing.T) {
	t.Parallel()
	for plan, want := range map[string]string{
		"\n## Plan: add hello.txt\n\n1. Write it\n2. Check it\n": "Plan: add hello.txt (2 more lines)",
		"#123 is the issue\nfix it":                              "#123 is the issue (1 more line)",
		"Just do it":                                             "Just do it",
		"#\tTabbed heading":                                      "Tabbed heading",
	} {
		input, err := json.Marshal(map[string]string{"plan": plan, "planFilePath": "/p.md"})
		if err != nil {
			t.Fatal(err)
		}
		if got := ToolSummary(input); got != want {
			t.Errorf("ToolSummary(%q) = %q, want %q", plan, got, want)
		}
	}
}
