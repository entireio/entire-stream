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
		{`{"jsonrpc":"2.0","method":"session/update","params":"bogus"}`, `session/update (unparsed)`},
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
