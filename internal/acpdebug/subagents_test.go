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

// run feeds a fixture through recognize the way the tracker does, keeping a
// minimal task map (fields merged with mergeFields), and returns it plus the
// recognitions in order. (open is built from a map, so not oldest-first;
// that is fine here: two or more open Copilot tasks are never attributed.)
func run(t *testing.T, ups []update) (map[string]*task, []recognition) {
	t.Helper()
	tasks := map[string]*task{}
	var rs []recognition
	for _, u := range ups {
		var open []*task
		for _, tk := range tasks {
			if tk.Agent == agentCopilot && !tk.finished && !tk.Abandoned {
				open = append(open, tk)
			}
		}
		r := recognize(u, tasks, open)
		rs = append(rs, r)
		if r.Task != nil {
			tk := tasks[r.Task.ToolCallID]
			if tk == nil {
				tk = &task{ToolCallID: r.Task.ToolCallID, Agent: r.Task.Agent}
				tasks[tk.ToolCallID] = tk
			}
			mergeFields(tk, r.Task)
		}
		if tk := tasks[u.ToolCallID]; tk != nil && (u.Status == callCompleted || u.Status == callFailed) {
			tk.finished = true
		}
	}
	return tasks, rs
}

func TestRecognizeClaude(t *testing.T) {
	ups := fixture(t, "claude")
	tasks, rs := run(t, ups)
	tk := tasks["toolu_015oYztDuCoiRbPCYHhet5oB"]
	if tk == nil || len(tasks) != 1 {
		t.Fatalf("tasks = %v", tasks)
	}
	if tk.Agent != agentClaude || tk.Type != "general-purpose" || tk.Description != "Read hello.txt contents" ||
		tk.ChildID != "a43e24954e17f399e" || tk.Model != "claude-opus-5-5" {
		t.Errorf("task = %+v", tk)
	}
	if tk.DurationMs == nil || *tk.DurationMs != 7192 || tk.ToolUses == nil || *tk.ToolUses != 1 {
		t.Errorf("duration/tool uses = %v %v", tk.DurationMs, tk.ToolUses)
	}
	want := tokenUsage{Input: 2, Output: 145, CachedRead: 26217, CachedWrite: 5672, Thought: 79, Total: 32036}
	if tk.Tokens == nil || *tk.Tokens != want {
		t.Errorf("tokens = %+v, want %+v", tk.Tokens, want)
	}
	if !strings.Contains(tk.Result, "The file") {
		t.Errorf("result = %q", tk.Result)
	}
	// While the subagent ran, Claude's content echoed the prompt: not a result.
	tasks5, _ := run(t, ups[:5])
	if r := tasks5["toolu_015oYztDuCoiRbPCYHhet5oB"].Result; r != "" {
		t.Errorf("result while running = %q, want none", r)
	}
	nested := 0
	for i, u := range ups {
		if u.ToolCallID == "toolu_019wKTj8vPF41MWfVx6aRRxs" {
			nested++
			if rs[i].Belongs != "toolu_015oYztDuCoiRbPCYHhet5oB" {
				t.Errorf("nested update %d belongs to %q", i, rs[i].Belongs)
			}
		}
	}
	if nested == 0 {
		t.Fatal("fixture has no nested call")
	}
}

func TestRecognizeOpenCode(t *testing.T) {
	tasks, _ := run(t, fixture(t, "opencode"))
	tk := tasks["818d8c45-9fe2-4a8a-b8ef-c899d1e0e218"]
	if tk == nil || tk.Agent != agentOpenCode || tk.Type != "general" || tk.Description != "read hello.txt and report contents" ||
		tk.ChildID != "ses_ee2bc70b0ffe62rsaFrN3KPWSM" || tk.Model != "big-pickle" || tk.Tokens != nil {
		t.Errorf("task = %+v", tk)
	}
}

func TestRecognizeCursor(t *testing.T) {
	tasks, _ := run(t, fixture(t, "cursor"))
	tk := tasks["tool_bbdd77ce-3e46-4030-aa28-01db7e9ff5f"]
	if tk == nil || tk.Agent != agentCursor || tk.Type != "unspecified" || tk.Description != "Read hello.txt contents" ||
		tk.ChildID != "" || tk.DurationMs == nil || *tk.DurationMs != 7597 {
		t.Errorf("task = %+v", tk)
	}
}

func TestRecognizeCopilot(t *testing.T) {
	ups := fixture(t, "copilot")
	tasks, rs := run(t, ups)
	tk := tasks["toolu_01SrMS5whHusy3ukoF1K4Got"]
	if tk == nil || tk.Agent != agentCopilot || tk.Type != "explore" || tk.Description != "Read hello.txt" ||
		tk.ChildID != "ba112857-0775-4d5c-aea1-e0fa6cd14459" || tk.Result != "hi" {
		t.Errorf("task = %+v", tk)
	}
	for i, u := range ups {
		if u.ToolCallID == "call_QjDWvKEbMi7QgvFkdFMOf2Nw" && rs[i].Belongs != tk.ToolCallID {
			t.Errorf("nested update %d belongs to %q", i, rs[i].Belongs)
		}
	}
}

func TestRecognizeCopilotAmbiguousAndConflict(t *testing.T) {
	a := &task{ToolCallID: "A", Agent: agentCopilot}
	b := &task{ToolCallID: "B", Agent: agentCopilot}
	nested := updateOf(t, `{"sessionUpdate":"tool_call","toolCallId":"n1","_meta":{"github.com/copilot":{"agentId":"x"}}}`)
	r := recognize(nested, map[string]*task{"A": a, "B": b}, []*task{a, b})
	if r.Belongs != "" || r.Unattributed != 2 {
		t.Errorf("two open: %+v", r)
	}
	a.ChildID = "first"
	r = recognize(nested, map[string]*task{"A": a}, []*task{a})
	if r.Belongs != "A" || r.Task != nil || r.Warn == "" {
		t.Errorf("conflicting id: %+v", r)
	}
	r = recognize(nested, map[string]*task{}, nil)
	if r.Belongs != "" || r.Task != nil || r.Unattributed != 0 {
		t.Errorf("none open: %+v", r)
	}
}

func TestRecognizeIgnoresOrdinaryAndMalformed(t *testing.T) {
	for _, u := range []string{
		`{"sessionUpdate":"tool_call","toolCallId":"r","title":"Read","kind":"read","rawInput":{"path":"x"}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"r","status":"completed","rawOutput":"x"}`,
		`{"sessionUpdate":"tool_call","toolCallId":"","rawInput":{"_toolName":"task"}}`,
		`{"sessionUpdate":"tool_call","toolCallId":"r","rawInput":[1,2],"_meta":{"claudeCode":"nope"}}`,
	} {
		if r := recognize(updateOf(t, u), map[string]*task{}, nil); r.Task != nil || r.Belongs != "" {
			t.Errorf("recognize(%s) = %+v", u, r)
		}
	}
}
