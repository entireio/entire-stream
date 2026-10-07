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
		{`{"jsonrpc":"2.0","id":1,"method":"elicitation/create","params":{}}`, roleAgent},
		{`{"jsonrpc":"2.0","method":"elicitation/complete","params":{}}`, roleAgent},
		// Unknown: errors answer either side; some methods go both ways.
		{`{"jsonrpc":"2.0","method":"$/cancel_request","params":{}}`, ""},
		{`{"jsonrpc":"2.0","method":"mcp/message","params":{}}`, ""},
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

const turnEndWithUsage = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"end_turn","response":{"stopReason":"end_turn","usage":{"inputTokens":10,"outputTokens":2249,"cachedReadTokens":177236,"cachedWriteTokens":34260,"totalTokens":213755}}}}}}}}`

// The agent's per-turn token usage (in the prompt response a mirroring
// client forwards with its turn end) is kept on the turn and totalled.
func TestTurnUsageRecordedAndTotalled(t *testing.T) {
	h := newHarness(t)
	hdr := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	for i := 0; i < 2; i++ {
		h.postJSON(hdr, chunk("s1", "work"))
		h.postJSON(hdr, `{"jsonrpc":"2.0","id":"turn-x","result":{"stopReason":"end_turn"}}`)
		h.postJSON(hdr, turnEndWithUsage)
	}
	mustContain(t, h.out.String(), "turn end (end_turn) tokens: total 213755 (in 10, out 2249, cache read 177236, cache write 34260)")
	var ss []struct {
		Turns []struct {
			Usage struct {
				TotalTokens int `json:"totalTokens"`
			} `json:"usage"`
		} `json:"turns"`
		Tokens struct {
			Total      int `json:"totalTokens"`
			Output     int `json:"outputTokens"`
			CachedRead int `json:"cachedReadTokens"`
		} `json:"tokens"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) != 1 {
		t.Fatalf("sessions: %v", err)
	}
	s := ss[0]
	if len(s.Turns) != 2 || s.Turns[0].Usage.TotalTokens != 213755 || s.Turns[1].Usage.TotalTokens != 213755 {
		t.Errorf("turns = %+v", s.Turns)
	}
	if s.Tokens.Total != 2*213755 || s.Tokens.Output != 2*2249 || s.Tokens.CachedRead != 2*177236 {
		t.Errorf("tokens = %+v", s.Tokens)
	}
}

// Agent lines name the turn they belong to, and the usage and turn-end
// lines say who prompted it and what they asked.
func TestAgentLinesNameTheirTurnAndPrompt(t *testing.T) {
	h := newHarness(t)
	peyton := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1", "Authorization": bearer("peyton")}
	// A prompt typed in acp-chat arrives as its user_message_chunk.
	h.postJSON(peyton, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"add another greeting"}}}}`)
	mustContain(t, h.out.String(), `turn 1 started in s1 (prompt from @peyton (iss=https://entire.io): "add another greeting")`)
	before := len(h.out.String())
	h.postJSON(peyton, chunk("s1", "ok"))
	mustContain(t, h.out.String()[before:], "turn=1")
	before = len(h.out.String())
	h.postJSON(peyton, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"usage_update","used":5,"size":10,"_meta":{"_claude/origin":{"kind":"human"}}}}}`)
	mustContain(t, h.out.String()[before:], "turn=1", `↳ turn 1: @peyton (iss=https://entire.io) asked "add another greeting"`)
	h.postJSON(peyton, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"end_turn"}}`)

	// A prompt from another participant.
	alice := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: alice, "Authorization": bearer("alice")}, resumeS1)
	h.postJSON(map[string]string{headerConnectionID: alice, headerSessionID: "s1", "Authorization": bearer("alice")},
		`{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"now in French"}]}}`)
	before = len(h.out.String())
	h.postJSON(peyton, turnEndWithUsage)
	mustContain(t, h.out.String()[before:], `↳ turn 2: @alice (iss=https://entire.io) asked "now in French"`)

	var ss []struct {
		Turns []struct {
			By     string `json:"by"`
			Prompt string `json:"prompt"`
		} `json:"turns"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss[0].Turns) != 2 {
		t.Fatalf("sessions: %v %+v", err, ss)
	}
	if got := ss[0].Turns[1]; got.By != "@alice (iss=https://entire.io)" || got.Prompt != "now in French" {
		t.Errorf("turn 2 = %+v", got)
	}
}

// A turn the agent starts on its own says so (with the adapter's origin
// when it is not a person), and a person's lines inside a turn carry it too.
func TestTurnContextWithoutAPrompt(t *testing.T) {
	h := newHarness(t)
	hdr := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1", "Authorization": bearer("peyton")}
	h.postJSON(hdr, chunk("s1", "a background task finished"))
	before := len(h.out.String())
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"usage_update","used":5,"size":10,"_meta":{"_claude/origin":{"kind":"peer","from":"session-b"}}}}}`)
	mustContain(t, h.out.String()[before:], "↳ turn 1: started by the agent, not a client prompt (origin: peer from session-b)")

	before = len(h.out.String())
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s1"}}`)
	mustContain(t, h.out.String()[before:], "turn=1 who=@peyton")
}

// Permission decisions name who decided and how, and the outcome is kept
// on the tool call.
func TestPermissionDecisionsNameTheDecider(t *testing.T) {
	h := newHarness(t)
	hdr := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1", "Authorization": bearer("peyton")}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"tool_call","toolCallId":"t1","title":"rm -rf build/","status":"pending"}}}`)
	decide := func(tc, by string) string {
		before := len(h.out.String())
		h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"permission":{"state":"selected","toolCallId":"`+tc+`","optionId":"once","name":"Allow","kind":"allow_once","by":"`+by+`"}}}}}}`)
		return h.out.String()[before:]
	}
	mustContain(t, decide("t1", "user"), "↳ decided by @peyton (iss=https://entire.io), answering in the client's terminal")
	mustContain(t, decide("t2", "auto"), "↳ decided by @peyton (iss=https://entire.io)'s client automatically (no prompt shown)")
	got := decide("t3", "@alice (iss=debug-view)")
	if strings.Contains(got, "↳ decided by") {
		t.Errorf("a named decider needs no note: %s", got)
	}
	var ss []struct {
		ToolCalls map[string]struct {
			Permission string `json:"permission"`
		} `json:"toolCalls"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) != 1 {
		t.Fatal(err)
	}
	if p := ss[0].ToolCalls["t1"].Permission; p != `"Allow" (allow_once) by @peyton (iss=https://entire.io)` {
		t.Errorf("t1 permission = %q", p)
	}
}
