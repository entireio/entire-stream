package acpdebug

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fixture loads testdata/subagents/<name>.jsonl: one update per line.
func fixture(t *testing.T, name string) []update {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "subagents", name+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []update
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var u update
		if err := json.Unmarshal(sc.Bytes(), &u); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out = append(out, u)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func updateOf(t *testing.T, s string) update {
	t.Helper()
	var u update
	if err := json.Unmarshal([]byte(s), &u); err != nil {
		t.Fatal(err)
	}
	return u
}

func TestIsLaunch(t *testing.T) {
	for _, tc := range []struct {
		name, u, agent string
	}{
		{"claude Agent", `{"sessionUpdate":"tool_call","toolCallId":"a","title":"Task","kind":"think","rawInput":{},"_meta":{"claudeCode":{"toolName":"Agent"}}}`, agentClaude},
		{"claude legacy Task", `{"sessionUpdate":"tool_call","toolCallId":"a","_meta":{"claudeCode":{"toolName":"Task"}}}`, agentClaude},
		{"plain name", `{"sessionUpdate":"tool_call","toolCallId":"a","name":"Task"}`, agentNamed},
		{"air", `{"sessionUpdate":"tool_call","toolCallId":"a","_meta":{"air":{"subagent":true}}}`, agentAir},
		{"opencode", `{"sessionUpdate":"tool_call","toolCallId":"a","title":"task","kind":"think","rawInput":{}}`, agentOpenCode},
		{"cursor", `{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":{"_toolName":"task","prompt":"p"}}`, agentCursor},
		{"copilot", `{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":{"agent_type":"explore","prompt":"p"}}`, agentCopilot},
		{"guess", `{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":{"prompt":"p","subagent_type":"x"}}`, agentGuess},
	} {
		agent, ok := isLaunch(updateOf(t, tc.u))
		if !ok || agent != tc.agent {
			t.Errorf("%s: isLaunch = %q, %v; want %q", tc.name, agent, ok, tc.agent)
		}
	}
	for _, u := range []string{
		`{"sessionUpdate":"tool_call","toolCallId":"a","title":"Read file","kind":"read","rawInput":{"path":"x"}}`,
		`{"sessionUpdate":"tool_call","toolCallId":"a","kind":"execute","rawInput":{"command":"ls"}}`,
		`{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":{"prompt":"just a prompt field"}}`,
		`{"sessionUpdate":"tool_call","toolCallId":"a","title":"task","kind":"edit"}`,
		`{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":"not an object"}`,
		`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Task"}}`,
	} {
		if agent, ok := isLaunch(updateOf(t, u)); ok {
			t.Errorf("isLaunch(%s) = %q, want no match", u, agent)
		}
	}
}

func TestDescribeToolCallLabelsLaunches(t *testing.T) {
	for _, tc := range []struct{ u, want string }{
		{`{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":{"_toolName":"task","prompt":"p"}}`, "(subagent)"},
		{`{"sessionUpdate":"tool_call","toolCallId":"a","rawInput":{"prompt":"p","subagent_type":"x"}}`, "(subagent, guess)"},
	} {
		if got := describeToolCall(updateOf(t, tc.u)); !strings.Contains(got, tc.want) {
			t.Errorf("describeToolCall = %q, want %q in it", got, tc.want)
		}
	}
}
