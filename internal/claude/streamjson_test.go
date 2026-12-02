//nolint:goconst // table-driven expectations
package claude

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const spikeTurn = `{"type":"system","subtype":"hook_started","hook_id":"h1","session_id":"S1"}
{"type":"system","subtype":"init","cwd":"/repo","session_id":"S1","claude_code_version":"2.1.333","permissionMode":"default","slash_commands":["review","greet","compact","doctor"],"terminal_slash_commands":["doctor","color"],"skills":["greet"]}
{"type":"system","subtype":"commands_changed","commands":[{"name":"review","description":"Review a PR"}],"session_id":"S1"}
{"type":"user","message":{"role":"user","content":"run it in a subagent"},"session_id":"S1","parent_tool_use_id":null,"isReplay":true}
{"type":"assistant","message":{"model":"claude-haiku-5-5","role":"assistant","content":[{"type":"tool_use","id":"toolu_A","name":"Agent","input":{"description":"Run touch sub.txt","subagent_type":"general-purpose","prompt":"touch sub.txt"}}]},"parent_tool_use_id":null,"session_id":"S1"}
{"type":"system","subtype":"task_started","task_id":"a68154157b6159f38","tool_use_id":"toolu_A","description":"Run touch sub.txt","subagent_type":"general-purpose","is_backgrounded":false,"task_type":"local_agent","session_id":"S1"}
{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_B","name":"Bash","input":{"command":"touch sub.txt","description":"Create sub.txt"}}]},"parent_tool_use_id":"toolu_A","agent_id":"a68154157b6159f38","session_id":"S1"}
{"type":"control_request","request_id":"0c65","request":{"subtype":"can_use_tool","tool_name":"Bash","display_name":"Bash","input":{"command":"touch sub.txt","description":"Create sub.txt"},"description":"Create sub.txt","permission_suggestions":[{"type":"addRules","rules":[{"toolName":"Bash","ruleContent":"touch sub.txt"}],"behavior":"allow","destination":"localSettings"}],"tool_use_id":"toolu_B","agent_id":"a68154157b6159f38"}}
{"type":"control_response","response":{"subtype":"success","request_id":"0c65","response":{"behavior":"allow","updatedInput":{"command":"touch sub.txt"}}}}
{"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_B","type":"tool_result","content":"(Bash completed with no output)","is_error":false}]},"parent_tool_use_id":"toolu_A","session_id":"S1"}
{"type":"system","subtype":"background_tasks_changed","tasks":[{"task_id":"bjtgqflzj","task_type":"local_bash","description":"Run sleep 20 in background"}],"session_id":"S1"}
{"type":"assistant","message":{"model":"claude-haiku-5-5","role":"assistant","content":[{"type":"text","text":"OK"}]},"parent_tool_use_id":null,"session_id":"S1"}
{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","stop_reason":"end_turn","num_turns":2,"result":"OK","session_id":"S1"}
`

func describe(o Output) string {
	switch o.Kind {
	case OutInit:
		return fmt.Sprintf("init %s %s %v hidden %v", o.Init.Version, o.Init.PermissionMode, o.Init.Commands, o.Init.Hidden)
	case OutCommands:
		return fmt.Sprintf("commands %v", o.Init.Commands)
	case OutReplay:
		return "read " + o.Text
	case OutMessage:
		var b []string
		for _, bl := range o.Message.Blocks {
			b = append(b, bl.Kind+":"+bl.Tool+bl.Text)
		}
		return fmt.Sprintf("%s %v parent=%s sub=%q", o.Message.Role, b, o.Message.Parent, o.Message.Subagent)
	case OutPermission:
		p := o.Permission
		return fmt.Sprintf("permission %s %s %q sub=%q", p.RequestID, p.Tool, p.Summary, p.Subagent)
	case OutTasks:
		return fmt.Sprintf("tasks %d", len(o.Tasks))
	case OutResult:
		return "result " + o.Result.Reason
	case OutLocal:
		return fmt.Sprintf("local %q unavailable=%v", o.Text, o.Unavailable)
	case OutReset:
		return "reset " + o.Text
	case OutSubagents:
		return fmt.Sprintf("subagents %d", len(o.Subagents))
	}
	return "?"
}

func readAll(t *testing.T, lines string) []string {
	t.Helper()
	var r streamReader
	var got []string
	for line := range strings.SplitSeq(strings.TrimSpace(lines), "\n") {
		for _, o := range r.parse([]byte(line)) {
			got = append(got, describe(o))
		}
	}
	return got
}

func TestStreamJSONTurn(t *testing.T) {
	t.Parallel()
	want := []string{
		"init 2.1.333 default [{review } {greet } {compact }] hidden [doctor color]",
		"commands [{review Review a PR} {greet } {compact }]",
		"read run it in a subagent",
		"assistant [tool_use:Agent] parent= sub=\"\"",
		"subagents 1",
		"assistant [tool_use:Bash] parent=toolu_A sub=\"Run touch sub.txt\"",
		"permission 0c65 Bash \"touch sub.txt\" sub=\"Run touch sub.txt\"",
		"user [tool_result:(Bash completed with no output)] parent=toolu_A sub=\"Run touch sub.txt\"",
		"tasks 1",
		"assistant [text:OK] parent= sub=\"\"",
		"result completed",
	}
	got := readAll(t, spikeTurn)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestStreamJSONResultReasons(t *testing.T) {
	t.Parallel()
	for line, want := range map[string]string{
		`{"type":"result","subtype":"success","terminal_reason":"completed"}`:                                        "result completed",
		`{"type":"result","subtype":"success","terminal_reason":null}`:                                               "result completed",
		`{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_tools"}`:     "result interrupted",
		`{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming"}`: "result interrupted",
		`{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"api_error"}`:         "result failed",
		`{"type":"result","subtype":"error_max_turns","is_error":true,"terminal_reason":"max_turns"}`:                "result failed",
	} {
		if got := readAll(t, line); len(got) != 1 || got[0] != want {
			t.Errorf("%s: %v, want %s", line, got, want)
		}
	}
}

func TestStreamJSONLocalCommandsAndClear(t *testing.T) {
	t.Parallel()
	lines := `{"type":"system","subtype":"init","session_id":"S1","claude_code_version":"2.1.333","slash_commands":[]}
{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"/help isn't available in this environment."}]},"parent_tool_use_id":null,"local_command_outcome":{"kind":"unavailable_headless"},"session_id":"S1"}
{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"Current model: Haiku 5.5"}]},"parent_tool_use_id":null,"local_command_run":{"command":"model"},"session_id":"S1"}
{"type":"user","message":{"role":"user","content":"<local-command-stdout>Compacted </local-command-stdout>"},"isReplay":true,"local_command_run":{"command":"compact"},"session_id":"S1"}
{"type":"conversation_reset","new_conversation_id":"4ad8d511-a8bd-4ecd-9f83-569c9630b95a","trigger":"clear","session_id":"S1"}
{"type":"system","subtype":"background_tasks_changed","tasks":[],"session_id":"S1"}
{"type":"system","subtype":"init","session_id":"S2","claude_code_version":"2.1.333","slash_commands":[]}`
	want := []string{
		"init 2.1.333  [] hidden []",
		`local "/help isn't available in this environment." unavailable=true`,
		`local "Current model: Haiku 5.5" unavailable=false`,
		`local "Compacted" unavailable=false`,
		"tasks 0",
		"reset S2",
		"init 2.1.333  [] hidden []",
	}
	if got := readAll(t, lines); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// /clear continues only as a session ID that can name a session: one
// that could be a path is passed over for the next line's.
func TestStreamJSONClearToAnInvalidSessionID(t *testing.T) {
	t.Parallel()
	lines := `{"type":"system","subtype":"init","session_id":"S1","claude_code_version":"2.1.333","slash_commands":[]}
{"type":"conversation_reset","trigger":"clear","session_id":"S1"}
{"type":"system","subtype":"background_tasks_changed","tasks":[],"session_id":"../../etc"}
{"type":"system","subtype":"background_tasks_changed","tasks":[],"session_id":"S2"}`
	want := []string{"init 2.1.333  [] hidden []", "tasks 0", "reset S2", "tasks 0"}
	if got := readAll(t, lines); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The permission summary names what the tool would do; suggestions that
// write settings are never carried.
func TestPermissionSummary(t *testing.T) {
	t.Parallel()
	for tool, input := range map[string]string{
		"Bash":  `{"command":"git push origin main","description":"Push"}`,
		"Edit":  `{"file_path":"/repo/a.go","old_string":"x","new_string":"y"}`,
		"Write": `{"file_path":"/repo/b.go","content":"package b"}`,
		"Fetch": `{"url":"https://example.com"}`,
	} {
		got := permissionSummary("", json.RawMessage(input))
		want := map[string]string{"Bash": "git push origin main", "Edit": "/repo/a.go", "Write": "/repo/b.go", "Fetch": "https://example.com"}[tool]
		if got != want {
			t.Errorf("%s: %q, want %q", tool, got, want)
		}
	}
}

// A turn's init gives the model too; a subagent runs from its
// task_started to its task_notification.
func TestStreamJSONModelAndRunningSubagents(t *testing.T) {
	t.Parallel()
	var r streamReader
	var got []string
	for _, line := range []string{
		`{"type":"system","subtype":"init","session_id":"S1","claude_code_version":"2.1.333","permissionMode":"auto","model":"claude-haiku-5-5","slash_commands":[]}`,
		`{"type":"system","subtype":"task_started","task_id":"t1","tool_use_id":"toolu_A","description":"find the race","subagent_type":"Explore","task_type":"local_agent","session_id":"S1"}`,
		`{"type":"system","subtype":"task_started","task_id":"b1","tool_use_id":"toolu_B","description":"Sleep","task_type":"local_bash","session_id":"S1"}`,
		`{"type":"system","subtype":"task_notification","task_id":"t1","tool_use_id":"toolu_A","status":"completed","session_id":"S1"}`,
	} {
		for _, o := range r.parse([]byte(line)) {
			if o.Kind == OutInit {
				got = append(got, "init "+o.Init.PermissionMode+" "+o.Init.Model)
			}
			if o.Kind == OutSubagents {
				got = append(got, fmt.Sprint("subagents ", o.Subagents))
			}
		}
	}
	want := "[init auto claude-haiku-5-5 subagents [{t1 find the race Explore toolu_A false}] subagents []]"
	if fmt.Sprint(got) != want {
		t.Fatalf("got  %v\nwant %s", got, want)
	}
}

// A resumed console shows the conversation so far, folded from the
// transcript: prompts as user text, Claude's messages as they came.
func TestHistoryFoldsTheTranscript(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	write(t, e.transcript(e.repo, sessionID),
		`{"type":"user","message":{"role":"user","content":"fix the test"},"sessionId":"`+sessionID+`","cwd":`+jsonString(e.repo)+`}`+"\n", // escaped: a Windows path has backslashes
		`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"on it"},{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"go test"}}]},"sessionId":"`+sessionID+`"}`+"\n",
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]},"sessionId":"`+sessionID+`"}`+"\n",
		`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"fixed"}]},"sessionId":"`+sessionID+`"}`+"\n")
	s, err := Locate(e.cfg, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := History(s, 3)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range msgs {
		for _, b := range m.Blocks {
			got = append(got, m.Role+" "+b.Kind+" "+b.Text+b.Tool)
		}
	}
	want := "[assistant text on it assistant tool_use Bash user tool_result ok assistant text fixed]" // the latest 3 messages
	if fmt.Sprint(got) != want {
		t.Fatalf("history %v\nwant    %s", got, want)
	}
}

// A long transcript gives its latest messages, in order, whatever its
// length: what came before is dropped while it's read.
func TestHistoryOfALongTranscriptIsTheLatest(t *testing.T) {
	t.Parallel()
	const limit = 3
	var lines, texts []string
	for i := range 10 * limit {
		lines = append(lines,
			`{"type":"user","message":{"role":"user","content":"prompt `+strconv.Itoa(i)+`"},"sessionId":"`+sessionID+`"}`+"\n",
			`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"reply `+strconv.Itoa(i)+`"}]},"sessionId":"`+sessionID+`"}`+"\n")
		texts = append(texts, "prompt "+strconv.Itoa(i), "reply "+strconv.Itoa(i))
	}
	for n := 1; n <= len(lines); n++ {
		e := newEnv(t)
		first := `{"type":"system","sessionId":"` + sessionID + `","cwd":` + jsonString(e.repo) + `}` + "\n" // where it ran
		write(t, e.transcript(e.repo, sessionID), append([]string{first}, lines[:n]...)...)
		s, err := Locate(e.cfg, sessionID)
		if err != nil {
			t.Fatal(err)
		}
		msgs, err := History(s, limit)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, m := range msgs {
			for _, b := range m.Blocks {
				got = append(got, b.Text)
			}
		}
		if want := texts[max(0, n-limit):n]; !slices.Equal(got, want) {
			t.Fatalf("%d messages: history %v, want %v", n, got, want)
		}
	}
}

// jsonString is s as a JSON string, escaped (a Windows path's backslashes).
func jsonString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return string(b)
}
