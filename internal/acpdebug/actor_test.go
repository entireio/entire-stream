package acpdebug

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSenderRole(t *testing.T) {
	upd := func(u string) string {
		return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":` + u + `}}`
	}
	cases := []struct{ msg, want string }{
		// The agent speaks: update content, its requests, its prompt results.
		{upd(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}`), roleAgent},
		{upd(`{"sessionUpdate":"tool_call","toolCallId":"t"}`), roleAgent},
		{upd(`{"sessionUpdate":"usage_update","used":1,"size":2}`), roleAgent},
		{upd(`{"sessionUpdate":"session_info_update","title":"T"}`), roleAgent},
		{`{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{}}`, roleAgent},
		{`{"jsonrpc":"2.0","id":1,"method":"fs/read_text_file","params":{}}`, roleAgent},
		{`{"jsonrpc":"2.0","id":1,"method":"terminal/create","params":{}}`, roleAgent},
		{`{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"end_turn"}}`, roleAgent},
		// The client (a person) speaks: prompts, cancels, answers, its own
		// echo of a prompt, and a mirroring client's _meta.entire annotations.
		{`{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{}}`, roleClient},
		{`{"jsonrpc":"2.0","method":"session/cancel","params":{}}`, roleClient},
		{`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{}}`, roleClient},
		{`{"jsonrpc":"2.0","id":"perm-1","result":{"outcome":{"outcome":"selected","optionId":"a"}}}`, roleClient},
		{upd(`{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"q"}}`), roleClient},
		{upd(`{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"end_turn"}}}}`), roleClient},
		// Unknown: errors answer either side.
		{`{"jsonrpc":"2.0","id":3,"error":{"code":-1,"message":"x"}}`, ""},
	}
	for _, tc := range cases {
		var m message
		if err := json.Unmarshal([]byte(tc.msg), &m); err != nil {
			t.Fatal(err)
		}
		if got := senderRole(m); got != tc.want {
			t.Errorf("senderRole(%s) = %q, want %q", tc.msg, got, tc.want)
		}
	}
}

// The log names the ACP party that said each message: the agent (by its
// agentInfo, once known) for what the agent says, carried "via" the client
// that posted it; the person for what a client says.
func TestLogAttributesMessagesToTheirACPSender(t *testing.T) {
	h := newHarness(t)
	conn := h.initialize()
	hdr := map[string]string{headerConnectionID: conn, headerSessionID: "s1", "Authorization": bearer("peyton")}
	peyton := "@peyton (iss=https://entire.io)"

	h.postJSON(hdr, chunk("s1", "before agent info"))
	mustContain(t, h.out.String(), "who=agent via="+peyton)

	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"agent":{"initialize":{"agentInfo":{"name":"claude-agent-acp","version":"0.31.0"}}}}}}}}`)
	h.postJSON(hdr, chunk("s1", "after"))
	mustContain(t, h.out.String(), "who=agent claude-agent-acp 0.31.0 via="+peyton)

	before := len(h.out.String())
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"q"}}}}`)
	got := h.out.String()[before:]
	if !strings.Contains(got, "who="+peyton) || strings.Contains(got, "via=") {
		t.Errorf("user message logged as %q", got)
	}

	before = len(h.out.String())
	h.postJSON(hdr, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"end_turn"}}`)
	mustContain(t, h.out.String()[before:], "who=agent claude-agent-acp 0.31.0 via="+peyton)

	var ss []struct {
		Agent string `json:"agent"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) != 1 || ss[0].Agent != "claude-agent-acp 0.31.0" {
		t.Errorf("sessions = %+v (%v)", ss, err)
	}
}

// A subagent session speaks as its root session's agent.
func TestSubagentUpdatesNameTheParentsAgent(t *testing.T) {
	h := newHarness(t)
	hdr := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"agent":{"initialize":{"agentInfo":{"name":"claude-agent-acp","version":"1"}}}}}}}}`)
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"explorer"}}}`)
	before := len(h.out.String())
	h.postJSON(hdr, chunk("k1", "from child"))
	mustContain(t, h.out.String()[before:], "who=agent claude-agent-acp 1 via=")
}
