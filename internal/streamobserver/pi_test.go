package streamobserver

import (
	"bufio"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func piLines(t *testing.T, name string) [][]byte {
	t.Helper()
	f, err := os.Open("testdata/pi/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out [][]byte
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		out = append(out, append([]byte(nil), sc.Bytes()...))
	}
	return out
}

func piDecodeAll(t *testing.T, d *piDecoder, lines [][]byte) []object {
	t.Helper()
	var out []object
	for _, l := range lines {
		u, err := d.line(l)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, u...)
	}
	return out
}

func entire(u object) object {
	m, ok := u["_meta"].(object)
	if !ok {
		return nil
	}
	e, ok := m["entire"].(object)
	if !ok {
		return nil
	}
	return e
}

func TestPiDecodeBasic(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	got := piDecodeAll(t, d, piLines(t, "basic.jsonl"))
	want := []struct{ kind, entry string }{
		{"user_message_chunk", "u1"},
		{"agent_thought_chunk", "a1"},
		{"tool_call", "a1"},
		{"tool_call_update", "r1"},
		{"agent_message_chunk", "a2"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d updates: %v", len(got), got)
	}
	for i, w := range want {
		if got[i][fieldSessionUpdate] != w.kind || entire(got[i])["entryId"] != w.entry {
			t.Errorf("%d: got %v", i, got[i])
		}
	}
	if entire(got[4])["replaces"] != "s1:1760608804000" || got[4]["messageId"] != "a2" {
		t.Errorf("assistant text: %v", got[4])
	}
	if got[3]["status"] != "completed" {
		t.Errorf("tool result: %v", got[3])
	}
	if d.lastStop != "stop" {
		t.Errorf("lastStop %q", d.lastStop)
	}
	if !d.final["s1:1760608804000"] {
		t.Error("final key not recorded")
	}
	if p := d.path("a2"); !slices.Equal(p, []string{"m0", "u1", "a1", "r1", "a2"}) {
		t.Errorf("path %v", p)
	}
	if again := piDecodeAll(t, d, piLines(t, "basic.jsonl")); len(again) != 0 {
		t.Errorf("re-read gave %d updates", len(again))
	}
}

func TestPiPrompt(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		`{"role":"user","content":"Task: x"}`,
		`{"role":"user","content":[{"type":"text","text":"Task: x"}]}`,
	} {
		if got, ok := piPrompt([]byte(raw)); !ok || got != "Task: x" {
			t.Errorf("%s: got %q %v", raw, got, ok)
		}
	}
	if _, ok := piPrompt([]byte(`{"role":"assistant","content":[]}`)); ok {
		t.Error("assistant message is not a prompt")
	}
}

func dropped(u object) []string {
	ids, ok := entire(u)["drop"].([]string)
	if !ok {
		return nil
	}
	return ids
}

// A skipped entry (label) between messages is no branch move; an entry
// whose parent is an older entry drops what came after that entry.
func TestPiBranchFromFile(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	lines := piLines(t, "branch.jsonl")
	piDecodeAll(t, d, lines[:6]) // up to the label
	got := piDecodeAll(t, d, lines[6:])
	if len(got) != 2 || !slices.Equal(dropped(got[0]), []string{"u2", "a2"}) || entire(got[1])["entryId"] != "u3" {
		t.Fatalf("got %v", got)
	}
}

// A Branch event moves the leaf at once; moving back resends the dropped
// entries (same entryIds) and drops the other branch.
func TestPiBranchMoveAndReturn(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	lines := piLines(t, "branch.jsonl")
	piDecodeAll(t, d, lines[:5]) // u1 a1 u2 a2
	got, ok := d.moveTo("a1")
	if !ok || len(got) != 1 || !slices.Equal(dropped(got[0]), []string{"u2", "a2"}) {
		t.Fatalf("move to a1: %v %v", got, ok)
	}
	if got := piDecodeAll(t, d, lines[6:]); len(got) != 1 { // u3 continues from a1: no move
		t.Fatalf("u3: %v", got)
	}
	got, ok = d.moveTo("a2")
	if !ok || len(got) != 3 || !slices.Equal(dropped(got[0]), []string{"u3"}) ||
		entire(got[1])["entryId"] != "u2" || entire(got[2])["entryId"] != "a2" {
		t.Fatalf("back to a2: %v", got)
	}
}

// Moving to before the first entry drops everything; an unknown target is refused.
func TestPiBranchResetAndUnknown(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	piDecodeAll(t, d, piLines(t, "branch.jsonl")[:3])
	if _, ok := d.moveTo("nope"); ok {
		t.Fatal("moved to an unknown entry")
	}
	got, ok := d.moveTo("")
	if !ok || len(got) != 1 || !slices.Equal(dropped(got[0]), []string{"u1", "a1"}) {
		t.Fatalf("reset: %v", got)
	}
}

func TestPiTaskMatching(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("p")
	call := func(id, args string) {
		tool := "subagent"
		if id == "t1" {
			tool = "todo"
		}
		line := `{"type":"message","id":"` + id + `","parentId":` + strconv.Quote(d.leaf) + `,"message":{"role":"assistant","content":[{"type":"toolCall","id":"` + id + `","name":"` + tool + `","arguments":` + args + `}],"timestamp":1}}`
		if d.leaf == "" {
			line = strings.Replace(line, `"parentId":""`, `"parentId":null`, 1)
		}
		if _, err := d.line([]byte(line)); err != nil {
			t.Fatal(err)
		}
	}
	call("t1", `{"task":"find x"}`) // another tool with a task argument is not a launch
	call("c1", `{"agent":"scout","task":"find x"}`)
	call("c2", `{"tasks":[{"agent":"a","task":"same"},{"agent":"b","task":"same"}]}`)
	call("c3", `{"chain":[{"agent":"w","task":"step one"},{"agent":"r","task":"review: {previous} now"}]}`)
	for _, tc := range []struct{ prompt, call, agent string }{
		{"Task: find x", "c1", "scout"},
		{"Task: same", "c2", "a"},
		{"Task: same", "c2", "b"},
		{"Task: step one", "c3", "w"},
		{"Task: review: long output here now", "c3", "r"},
	} {
		callID, agent, task, ok := d.match(tc.prompt)
		if !ok || callID != tc.call || agent != tc.agent || task != strings.TrimPrefix(tc.prompt, "Task: ") {
			t.Errorf("%q: got %s %s %v", tc.prompt, callID, agent, ok)
		}
	}
	if _, _, _, ok := d.match("Task: find x"); ok {
		t.Error("a task matched twice")
	}
	// The tool result closes the call.
	if _, err := d.line([]byte(`{"type":"message","id":"r1","parentId":"c3","message":{"role":"toolResult","toolCallId":"c1","toolName":"subagent","content":[],"isError":true,"timestamp":2}}`)); err != nil {
		t.Fatal(err)
	}
	if got := d.takeClosed(); len(got) != 1 || got[0] != (piClosed{callID: "c1", failed: true}) {
		t.Fatalf("closed %v", got)
	}
}

// Past the resend limit an entry's updates are forgotten, but a branch move
// away from it still drops it.
func TestPiResendLimit(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	for i := 0; i <= piResendLimit; i++ {
		d.keep(strconv.Itoa(i), []object{{}})
	}
	if !d.forgot || len(d.sent) != piResendLimit {
		t.Errorf("forgot %v, sent %d", d.forgot, len(d.sent))
	}
}

func TestPiFailedToolResultAndError(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	got := piDecodeAll(t, d, [][]byte{
		[]byte(`{"type":"message","id":"r1","parentId":null,"message":{"role":"toolResult","toolCallId":"c","content":[{"type":"text","text":"boom"}],"isError":true,"timestamp":1}}`),
		[]byte(`{"type":"message","id":"a1","parentId":"r1","message":{"role":"assistant","content":[],"stopReason":"error","errorMessage":"rate limited","timestamp":2}}`),
	})
	if len(got) != 2 || got[0]["status"] != "failed" {
		t.Fatalf("tool result: %v", got)
	}
	c, ok := got[1][fieldContent].(object)
	if !ok || c["text"] != "[error] rate limited" || entire(got[1])["entryId"] != "a1" || entire(got[1])["replaces"] != "s1:2" {
		t.Errorf("error update: %v", got[1])
	}
}

// A subagent call's result (Pi 0.70.2's shape) carries its children's
// summed usage, not its details (which hold every child's messages).
func TestPiSubagentUsage(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	got := piDecodeAll(t, d, [][]byte{
		[]byte(`{"type":"message","id":"r1","parentId":null,"timestamp":"2026-10-18T12:09:40.701Z","message":{"role":"toolResult","toolCallId":"toolu_01","toolName":"subagent","content":[{"type":"text","text":"Parallel: 2/2 succeeded"}],"details":{"mode":"parallel","agentScope":"user","projectAgentsDir":null,"results":[{"agent":"scout","agentSource":"project","task":"List all files","exitCode":0,"messages":[{"role":"user","content":[{"type":"text","text":"Task: List all files"}]}],"stderr":"","usage":{"input":23,"output":628,"cacheRead":4124,"cacheWrite":5175,"cost":0.010044150000000002,"contextTokens":5629,"turns":2},"model":"claude-haiku-4-5","stopReason":"stop"},{"agent":"scout","agentSource":"project","task":"Count the lines","exitCode":0,"messages":[],"stderr":"","usage":{"input":23,"output":554,"cacheRead":4127,"cacheWrite":5199,"cost":0.00970445,"contextTokens":5555,"turns":2},"model":"claude-haiku-4-5","stopReason":"stop"}]},"isError":false,"timestamp":1792440580701}}`),
	})
	if len(got) != 1 {
		t.Fatalf("updates: %v", got)
	}
	want := object{"inputTokens": int64(46), "outputTokens": int64(1182), "cachedReadTokens": int64(8251), "cachedWriteTokens": int64(10374), "totalTokens": int64(19853)}
	if u, ok := entire(got[0])["subagentUsage"].(object); !ok || !maps.Equal(u, want) {
		t.Errorf("subagent usage = %v, want %v", entire(got[0])["subagentUsage"], want)
	}
}

// A `!cmd` run before the first prompt is written before it: the early
// prompt still matches the first user entry and isn't sent twice.
func TestPiFirstPromptAfterBash(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	d.firstPrompt("one")
	got := piDecodeAll(t, d, [][]byte{
		[]byte(`{"type":"message","id":"b1","parentId":null,"message":{"role":"bashExecution","command":"ls","output":"x","exitCode":0,"cancelled":false,"truncated":false,"timestamp":1}}`),
		[]byte(`{"type":"message","id":"u1","parentId":"b1","message":{"role":"user","content":[{"type":"text","text":"one"}],"timestamp":2}}`),
	})
	if len(got) != 0 {
		t.Fatalf("prompt sent again: %v", got)
	}
	if got, ok := d.moveTo(""); !ok || len(got) != 1 || !slices.Equal(dropped(got[0]), []string{"prompt"}) {
		t.Fatalf("reset: %v", got)
	}
}

// An entry whose parent was never read (a skipped entry) is not a move to
// an unknown branch, which would drop everything shown: it continues the
// shown branch.
func TestPiUnknownParentDropsNothing(t *testing.T) {
	t.Parallel()
	d := newPiDecoder("s1")
	piDecodeAll(t, d, piLines(t, "branch.jsonl")[:3]) // u1 a1
	got, err := d.line([]byte(`{"type":"message","id":"u9","parentId":"lost","message":{"role":"user","content":"x","timestamp":9}}`))
	if err != nil || len(got) != 1 || entire(got[0])["entryId"] != "u9" {
		t.Fatalf("got %v %v", got, err)
	}
}
