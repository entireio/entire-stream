package acpdebug

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSummarize(t *testing.T) {
	update := func(u string) string {
		return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":` + u + `}}`
	}
	cases := []struct{ msg, want string }{
		{update(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi\nthere"}}`), `session/update agent_message_chunk: "hi there"`},
		{update(`{"sessionUpdate":"user_message_chunk","content":{"type":"image","data":"..."}}`), `session/update user_message_chunk: <image 3 bytes b64>`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"call_1","title":"Read file","status":"pending"}`), `session/update tool_call: call_1 "Read file" [pending]`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"call_1","status":"completed"}`), `session/update tool_call_update: call_1 [completed]`},
		{update(`{"sessionUpdate":"plan","entries":[{},{}]}`), `session/update plan: 2 entries`},
		{update(`{"sessionUpdate":"usage_update","used":53000,"size":200000}`), `session/update usage_update: 53000/200000`},
		{update(`{"sessionUpdate":"current_mode_update"}`), `session/update current_mode_update`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"diff","path":"a.go","oldText":"x\ny\n","newText":"a\nb\nc"}]}`), `session/update tool_call_update: t {diff a.go -2/+3}`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"diff","path":"n.go","oldText":null,"newText":"a\nb"}]}`), `session/update tool_call_update: t {diff n.go -0/+2}`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"diff","path":"n.go","newText":"a"}]}`), `session/update tool_call_update: t {diff n.go -0/+1}`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"terminal","terminalId":"term1"}]}`), `session/update tool_call_update: t {terminal term1}`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"content","content":{"type":"text","text":"ok"}}]}`), `session/update tool_call_update: t {"ok"}`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","_meta":{"claudeCode":{"toolName":"Read"}}}`), `session/update tool_call: c Read  meta:claudeCode`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","name":"Bash","_meta":{"claudeCode":{"toolName":"Read"}}}`), `session/update tool_call: c Bash  meta:claudeCode`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","_meta":{"air":{"skill":{"name":"brainstorm"}}}}`), `session/update tool_call: c skill=brainstorm  meta:air`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","name":"Skill","rawInput":{"skill":"tdd"}}`), `session/update tool_call: c Skill skill=tdd +rawInput`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","name":"Agent"}`), `session/update tool_call: c Agent (subagent)`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","name":"Task"}`), `session/update tool_call: c Task (subagent)`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","_meta":{"air":{"subagent":true}}}`), `session/update tool_call: c (subagent)  meta:air`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","locations":[{},{}]}`), `session/update tool_call: c locations=2`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"c","rawInput":{}}`), `session/update tool_call: c +rawInput`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"c","rawInput":{},"rawOutput":"x"}`), `session/update tool_call_update: c +rawInput+rawOutput`},
		{update(`{"sessionUpdate":"plan","entries":[],"_meta":{"zeta":{},"air":{}}}`), `session/update plan: 0 entries  meta:air,zeta`},
		{update(`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`), `session/update state_update: idle (end_turn)`},
		{update(`{"sessionUpdate":"state_update","state":"running"}`), `session/update state_update: running`},
		{update(`{"sessionUpdate":"state_update"}`), `session/update state_update`},
		{update(`{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"a"},{"name":"b"}]}`), `session/update available_commands_update: 2 (/a /b)`},
		{update(`{"sessionUpdate":"current_mode_update","currentModeId":"code"}`), `session/update current_mode_update: code`},
		{update(`{"sessionUpdate":"session_info_update","title":"My  title"}`), `session/update session_info_update: title "My title"`},
		{update(`{"sessionUpdate":"usage_update","used":5,"size":10,"cost":{"amount":0.371,"currency":"USD"}}`), `session/update usage_update: 5/10 cost 0.3710 USD`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"end_turn"}}}}`), `session/update session_info_update: turn end (end_turn)  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"error","error":{"code":-32000,"message":"boom"}}}}}`), `session/update session_info_update: turn end (error: -32000 boom)  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"permission":{"state":"pending","toolCall":{"toolCallId":"t2","title":"Run A"},"options":[{"name":"Allow","kind":"allow_once"},{"name":"No","kind":"reject_once"}]}}}}`), `session/update session_info_update: permission requested: t2 "Run A" options: "Allow" (allow_once), "No" (reject_once)  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"permission":{"state":"selected","toolCallId":"t2","optionId":"allow","name":"Allow","kind":"allow_once","by":"auto"}}}}`), `session/update session_info_update: permission t2 → "Allow" (allow_once) by auto  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"permission":{"state":"cancelled","toolCallId":"t2","by":"cancel"}}}}`), `session/update session_info_update: permission t2 → cancelled by cancel  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"agent":{"initialize":{"agentInfo":{"name":"claude-code","version":"1.0"}},"session":{"modes":{"currentModeId":"default"},"models":{"currentModelId":"opus"}}}}}}`), `session/update session_info_update: agent claude-code 1.0 mode=default model=opus  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"cancel":{"by":"pm"}}}}`), `session/update session_info_update: cancel requested by pm  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","title":"T","_meta":{"entire":{"cancel":{"by":"pm"}}}}`), `session/update session_info_update: title "T"; cancel requested by pm  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"end_turn","response":{"usage":{"inputTokens":1,"outputTokens":2,"totalTokens":3}}}}}}`), `session/update session_info_update: turn end (end_turn) tokens: total 3 (in 1, out 2, cache read 0, cache write 0)  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"agent":{"initialize":{"agentInfo":{"name":"a","version":"1"}},"session":{"configOptions":[{"id":"mode","currentValue":"plan"},{"id":"model","currentValue":"opus"},{"id":"effort","currentValue":"high"},{"id":"fast","currentValue":"off"}]}}}}}`), `session/update session_info_update: agent a 1 mode=plan model=opus effort=high fast=off  meta:entire`},
		{update(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"clientRequest":{"method":"session/set_config_option","params":{"configId":"effort","value":"` + strings.Repeat("x", 500) + `"}}}}}`), `session/update session_info_update: client request session/set_config_option effort=` + strings.Repeat("x", previewLen) + `…: ok  meta:entire`},
		{update(`{"sessionUpdate":"subagent_spawned","subagentSessionId":"sub1","name":"explorer","task":"find\nthings"}`), `session/update subagent_spawned: sub1 "explorer" task="find things"`},
		{update(`{"sessionUpdate":"subagent_update","sessionId":"s2","title":"Working"}`), `session/update subagent_update: s2 "Working"`},
		{update(`{"sessionUpdate":"subagent_state_update","subagentSessionId":"sub1","state":"running"}`), `session/update subagent_state_update: sub1 → running`},
		{update(`{"sessionUpdate":"async_task_spawned","asyncTaskId":"a1","description":"build it"}`), `session/update async_task_spawned: a1 "build it"`},
		{update(`{"sessionUpdate":"async_task_spawned","asyncTaskId":"a1","name":"n","description":"d"}`), `session/update async_task_spawned: a1 "n"`},
		{update(`{"sessionUpdate":"async_task_progress","asyncTaskId":"a1","state":"running"}`), `session/update async_task_progress: a1 running`},
		{update(`{"sessionUpdate":"async_task_state_update","asyncTaskId":"a1","state":"done"}`), `session/update async_task_state_update: a1 done`},
		{update(`{"sessionUpdate":"compaction_update","compactionId":"c1","status":"started"}`), `session/update compaction_update: c1 started`},
		{update(`{"sessionUpdate":"terminal_update","terminalId":"t1","status":"running"}`), `session/update terminal_update: t1 running`},
		{update(`{"sessionUpdate":"terminal_output_chunk","terminalId":"t1"}`), `session/update terminal_output_chunk: t1`},
		{update(`{"sessionUpdate":"notice","severity":"warn","title":"careful"}`), `session/update notice [warn]: careful`},
		{update(`{"sessionUpdate":"notice","description":"fyi"}`), `session/update notice [info]: fyi`},
		{update(`{"sessionUpdate":"mystery_kind"}`), `session/update mystery_kind`},
		{update(`{"sessionUpdate":"agent_message_chunk","content":[{"type":"text","text":"a"},{"type":"image","mimeType":"image/png","data":"xx"}]}`), `session/update agent_message_chunk: "a"; <image image/png 2 bytes b64>`},
		{update(`{"sessionUpdate":"tool_call","toolCallId":"a\nb"}`), `session/update tool_call: a b`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"diff","path":"a\nb.go","newText":"x"}]}`), `session/update tool_call_update: t {diff a b.go -0/+1}`},
		{update(`{"sessionUpdate":"tool_call_update","toolCallId":"t","content":[{"type":"terminal","terminalId":"x\ny"}]}`), `session/update tool_call_update: t {terminal x y}`},
		{update(`{"sessionUpdate":"weird\nkind"}`), `session/update weird kind`},
		{`{"jsonrpc":"2.0","method":"session/update","params":"bogus"}`, `session/update (unparsed)`},
		{`{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"s","toolCall":{"toolCallId":"t","title":"Run X"},"options":[{"optionId":"a","name":"Allow","kind":"allow_once"},{"optionId":"n","name":"No","kind":"reject_once"}]}}`, `request session/request_permission id=1: "Run X" options: "Allow" (allow_once), "No" (reject_once)`},
		{`{"jsonrpc":"2.0","id":"perm-2","result":{"outcome":{"outcome":"selected","optionId":"a"}}}`, `response id="perm-2": selected option "a"`},
		{`{"jsonrpc":"2.0","id":"perm-2","result":{"outcome":{"outcome":"cancelled"}}}`, `response id="perm-2": cancelled`},
		{`{"jsonrpc":"2.0","id":3,"method":"session/prompt"}`, `request session/prompt id=3`},
		{`{"jsonrpc":"2.0","method":"session/cancel"}`, `notification session/cancel`},
		{`{"jsonrpc":"2.0","id":4,"result":{}}`, `response id=4`},
		{`{"jsonrpc":"2.0","id":5,"error":{"code":-1,"message":"x"}}`, `error response id=5: -1 x`},
	}
	for _, tc := range cases {
		var m message
		if err := json.Unmarshal([]byte(tc.msg), &m); err != nil {
			t.Fatal(err)
		}
		if got := summarize(m); got != tc.want {
			t.Errorf("summarize(%s)\n got  %s\n want %s", tc.msg, got, tc.want)
		}
	}
}

func TestPreviewTruncates(t *testing.T) {
	got := preview(strings.Repeat("é", 100))
	if want := strings.Repeat("é", previewLen) + "…"; got != want {
		t.Fatalf("got %q", got)
	}
}

func TestSummarizeBoundsMethod(t *testing.T) {
	for _, raw := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"` + strings.Repeat("m", 5000) + `"}`,
		`{"jsonrpc":"2.0","method":"` + strings.Repeat("m", 5000) + `"}`,
		`{"jsonrpc":"2.0","id":1,"method":"a\nb"}`,
	} {
		var m message
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatal(err)
		}
		got := summarize(m)
		if strings.Contains(got, "\n") || len([]rune(got)) > 200 {
			t.Errorf("summary not one bounded line: %q", got)
		}
	}
}

func TestLineCount(t *testing.T) {
	for in, want := range map[string]int{"": 0, "a": 1, "a\n": 1, "\n": 1, "a\nb": 2} {
		if got := lineCount(in); got != want {
			t.Errorf("lineCount(%q) = %d, want %d", in, got, want)
		}
	}
}
