package sessionsource

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// subagentFixture is a synthetic, Claude-shaped transcript: an Agent call
// launched in the background (its result says async_launched), a Read, and
// a foreground Agent call without a description.
const subagentFixture = "testdata/claude_subagents.jsonl"

// describeCall is one Describe call.
type describeCall struct {
	tool  string
	input string
}

// testNaming is an agent layer's naming: children are "parent/<agent ID>",
// a call is named by its tool and described by its input's "description".
func testNaming(calls *[]describeCall) *SubagentNaming {
	return &SubagentNaming{
		ChildSessionID: func(agentID string) string { return "parent/" + agentID },
		Describe: func(tool string, input json.RawMessage) (string, string) {
			if calls != nil {
				*calls = append(*calls, describeCall{tool, string(input)})
			}
			var in struct {
				Description string `json:"description"`
			}
			if json.Unmarshal(input, &in) != nil {
				return "tool " + tool, ""
			}
			return "tool " + tool, in.Description
		},
	}
}

func subagentTranscript(path string, naming *SubagentNaming) Transcript {
	tr := fileTranscript(path)
	tr.Subagents = naming
	return tr
}

func kinds(events []livestream.Event) []string {
	var k []string
	for _, e := range events {
		k = append(k, e.Kind)
	}
	return k
}

func TestSubagentSpawnedFollowsItsRecords(t *testing.T) {
	events := drain(t, newTestSource(t, subagentTranscript(subagentFixture, testNaming(nil))))
	want := []string{
		kindOpen,
		kindRecords,             // user prompt
		kindRecords, kindConfig, // assistant text, naming the model
		kindRecords,              // the Agent call
		kindRecords, kindSpawned, // its result names the agent
		kindRecords, kindRecords, // the Read and its result
		kindRecords,              // the second Agent call
		kindRecords, kindSpawned, // its result
		kindRecords, // the answer
	}
	if got := kinds(events); !slices.Equal(got, want) {
		t.Fatalf("kinds:\ngot  %v\nwant %v", got, want)
	}
	for _, c := range []struct {
		seq  int
		body string
	}{
		{7, `{"childSessionId":"parent/a0f3e9c2b1d4e5f60","toolCallId":"toolu_01Agent1","name":"tool Agent","task":"List the repo files"}`},
		{12, `{"childSessionId":"parent/a7c1d2e3f4a5b6c70","toolCallId":"toolu_01Agent2","name":"tool Agent","task":""}`},
	} {
		e := events[c.seq-1]
		if string(e.Body) != c.body {
			t.Errorf("seq %d body:\ngot  %s\nwant %s", c.seq, e.Body, c.body)
		}
		// The line's time, like its records event; no turn number.
		if records := events[c.seq-2]; !e.TS.Equal(records.TS) || e.Turn != 0 {
			t.Errorf("seq %d ts %s turn %d, want the line's %s and turn 0", c.seq, e.TS, e.Turn, records.TS)
		}
	}
	// The records event before a spawn carries the result naming the agent.
	if r := decodeRecords(t, events[5]); r[0].Op != transcript.OpResult || r[0].Result.Agent == nil || r[0].Result.Agent.ID != "a0f3e9c2b1d4e5f60" {
		t.Fatalf("seq 6 records %+v, want the result naming the agent", r)
	}
}

func TestSubagentsNilEmitsNoSpawns(t *testing.T) {
	with := drain(t, newTestSource(t, subagentTranscript(subagentFixture, testNaming(nil))))
	without := drain(t, newTestSource(t, subagentTranscript(subagentFixture, nil)))
	var records []livestream.Event
	for _, e := range with {
		if e.Kind != kindSpawned {
			records = append(records, e)
		}
	}
	if len(records) == len(with) {
		t.Fatal("the fixture has no subagent.spawned events")
	}
	requireSameEvents(t, without, records)
}

func TestSubagentDescribeGetsTheToolCall(t *testing.T) {
	var calls []describeCall
	drain(t, newTestSource(t, subagentTranscript(subagentFixture, testNaming(&calls))))
	want := []describeCall{
		{"Agent", `{"description":"List the repo files","subagent_type":"general-purpose","prompt":"List every file in this repository.","run_in_background":true}`},
		{"Read", `{"file_path":"/work/repo/README.md"}`},
		{"Agent", `{"subagent_type":"Explore","prompt":"Find where the tests live.\nReport the directories."}`},
	}
	if !slices.Equal(calls, want) {
		t.Fatalf("Describe calls:\ngot  %q\nwant %q", calls, want)
	}
}

func TestSubagentResetToEverySeqEqualsStraightRead(t *testing.T) {
	s := newTestSource(t, subagentTranscript(subagentFixture, testNaming(nil)))
	s.Ended()
	straight := drain(t, s)
	if !slices.Contains(kinds(straight), kindSpawned) {
		t.Fatal("the fixture has no subagent.spawned events")
	}
	for n := int64(1); n <= int64(len(straight))+1; n++ {
		if err := s.ResetTo(n); err != nil {
			t.Fatalf("ResetTo(%d): %v", n, err)
		}
		requireSameEvents(t, drain(t, s), straight[n-1:])
	}
	if err := s.ResetTo(int64(len(straight)) + 2); !shrunk(err) {
		t.Fatalf("ResetTo past the end: %v, want ErrTranscriptShrunk", err)
	}
}

func TestSubagentRepeatedResultSpawnsOnce(t *testing.T) {
	data := readFixture(t, subagentFixture)
	first := drain(t, newTestSource(t, subagentTranscript(subagentFixture, testNaming(nil))))
	// The first Agent call's result line, written again after the answer.
	var again []byte
	for line := range bytes.Lines(data) {
		if bytes.Contains(line, []byte(`"agentId":"a0f3e9c2b1d4e5f60"`)) {
			again = line
		}
	}
	path := writeTemp(t, append(bytes.Clone(data), again...))
	got := drain(t, newTestSource(t, subagentTranscript(path, testNaming(nil))))
	if len(got) != len(first)+1 || got[len(got)-1].Kind != kindRecords {
		t.Fatalf("kinds %v, want %v and one more records event", kinds(got), kinds(first))
	}
	requireSameEvents(t, got[:len(first)], first)
}

// recordsAdapter returns one line's records per line fed, by line number.
type recordsAdapter struct {
	lines [][]transcript.Record
	n     int
}

func (a *recordsAdapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for range bytes.Count(chunk, []byte("\n")) {
		if a.n < len(a.lines) {
			out = append(out, a.lines[a.n]...)
		}
		a.n++
	}
	return out
}

// An agent whose adapter inlines the result into the tool_use block, and one
// whose result targets the message's last tool_use block, spawn the same way;
// a restated message spawns nothing more.
func TestSubagentInlineAndUntargetedResults(t *testing.T) {
	inline := json.RawMessage(`[{"type":"tool_use","id":"call_1","name":"task","input":{"description":"inline"},"result":{"output":"","status":"success","agent":{"id":"child1"}}}]`)
	pending := json.RawMessage(`[{"type":"text","text":"x"},{"type":"tool_use","id":"call_2","name":"task","input":{"description":"untargeted"}}]`)
	lines := [][]transcript.Record{
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, Content: inline}},
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, Content: inline}}, // restated
		{{Op: transcript.OpMessage, ID: "m2", Role: transcript.TypeAssistant, Content: pending}},
		{{Op: transcript.OpResult, ID: "m2", Result: &transcript.ToolResult{Status: "success", Agent: &transcript.ToolResultAgent{ID: "child2"}}}},
		{{Op: transcript.OpResult, ID: "m2", Result: &transcript.ToolResult{Status: "success", Agent: &transcript.ToolResultAgent{ID: ""}}}},
	}
	path := writeTemp(t, []byte(strings.Repeat("{}\n", len(lines))))
	tr := subagentTranscript(path, testNaming(nil))
	tr.NewAdapter = func() Adapter { return &recordsAdapter{lines: lines} }
	events := drain(t, newTestSource(t, tr))
	want := []string{kindOpen, kindRecords, kindSpawned, kindRecords, kindRecords, kindRecords, kindSpawned, kindRecords}
	if got := kinds(events); !slices.Equal(got, want) {
		t.Fatalf("kinds:\ngot  %v\nwant %v", got, want)
	}
	if got, want := string(events[2].Body), `{"childSessionId":"parent/child1","toolCallId":"call_1","name":"tool task","task":"inline"}`; got != want {
		t.Errorf("inline spawn %s, want %s", got, want)
	}
	if got, want := string(events[6].Body), `{"childSessionId":"parent/child2","toolCallId":"call_2","name":"tool task","task":"untargeted"}`; got != want {
		t.Errorf("untargeted spawn %s, want %s", got, want)
	}
}

func TestSubagentFoldEqualsConvert(t *testing.T) {
	data := readFixture(t, subagentFixture)
	want, err := transcript.Convert(data, foldOpts)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(want, []byte(`"agent":{"id":"a0f3e9c2b1d4e5f60"}`)) {
		t.Fatalf("Convert does not carry the agent ID:\n%s", want)
	}
	events := drain(t, newTestSource(t, subagentTranscript(subagentFixture, testNaming(nil))))
	if !slices.Contains(kinds(events), kindSpawned) {
		t.Fatal("no subagent.spawned events between the records")
	}
	f := transcript.NewFolder(foldOpts)
	for _, e := range recordsEvents(events) {
		if _, err := f.Apply(decodeRecords(t, e)); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.Lines(); !bytes.Equal(got, want) {
		t.Fatalf("folded records differ from Convert:\ngot  %s\nwant %s", got, want)
	}
}

func TestSpawnTextIsCapped(t *testing.T) {
	long := strings.Repeat("é", maxSpawnText)
	p := newSpawns(&SubagentNaming{
		ChildSessionID: func(id string) string { return id },
		Describe:       func(string, json.RawMessage) (string, string) { return long, long },
	})
	content, err := json.Marshal([]map[string]any{{"type": "tool_use", "id": "c", "name": "t", "input": map[string]any{}, "result": map[string]any{"agent": map[string]any{"id": "a"}}}})
	if err != nil {
		t.Fatal(err)
	}
	bodies := p.feed([]transcript.Record{{Op: transcript.OpMessage, ID: "m", Content: content}})
	if len(bodies) != 1 {
		t.Fatalf("feed: %d bodies, want 1", len(bodies))
	}
	var b spawnBody
	if err := json.Unmarshal(bodies[0], &b); err != nil {
		t.Fatal(err)
	}
	if len(b.Name) > maxSpawnText+100 || !strings.Contains(b.Task, "[entire-stream: truncated") {
		t.Fatalf("name %d bytes, task %d bytes: not capped", len(b.Name), len(b.Task))
	}
}

// A parallel Agent call's result can come after the next assistant message
// began, with a tool call of its own: the result record targets the earlier
// message's key, and the spawn
// still links that call, with the description taken when it was seen.
func TestSubagentLateResultTargetsAnEarlierMessage(t *testing.T) {
	const (
		common = `"isSidechain":false,"userType":"external","entrypoint":"cli","cwd":"/work/repo","sessionId":"3f6c2a1e-9b7d-4c58-a0e2-5d1f8b4c7e90","version":"2.1.120"`
		usage  = `"usage":{"input_tokens":10,"output_tokens":5}`
	)
	lines := []string{
		`{"type":"user","message":{"role":"user","content":"Run two things at once."},"uuid":"u1","timestamp":"2026-10-20T10:00:01.000Z",` + common + `}`,
		`{"type":"assistant","message":{"id":"msg_A","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"tool_use","id":"toolu_A1","name":"Agent","input":{"description":"Late launch","subagent_type":"Explore","prompt":"Look around."}}],"stop_reason":null,` + usage + `},"uuid":"u2","timestamp":"2026-10-20T10:00:02.000Z",` + common + `}`,
		`{"type":"assistant","message":{"id":"msg_A","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"tool_use","id":"toolu_R1","name":"Read","input":{"file_path":"/work/repo/README.md"}}],"stop_reason":"tool_use",` + usage + `},"uuid":"u3","timestamp":"2026-10-20T10:00:03.000Z",` + common + `}`,
		`{"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_R1","type":"tool_result","content":"1\t# repo\n"}]},"uuid":"u4","timestamp":"2026-10-20T10:00:04.000Z","toolUseResult":{"type":"text","file":{"filePath":"/work/repo/README.md","content":"# repo\n","numLines":1,"startLine":1,"totalLines":1}},` + common + `}`,
		`{"type":"assistant","message":{"id":"msg_B","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"text","text":"Read done; one more."},{"type":"tool_use","id":"toolu_G1","name":"Glob","input":{"pattern":"*.go"}}],"stop_reason":"tool_use",` + usage + `},"uuid":"u5","timestamp":"2026-10-20T10:00:05.000Z",` + common + `}`,
		`{"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_A1","type":"tool_result","content":[{"type":"text","text":"Async agent launched successfully.\nagentId: a5e6f7a8b9c0d1e2f"}]}]},"uuid":"u6","timestamp":"2026-10-20T10:00:06.000Z","toolUseResult":{"isAsync":true,"status":"async_launched","agentId":"a5e6f7a8b9c0d1e2f","description":"Late launch","prompt":"Look around."},` + common + `}`,
		`{"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_G1","type":"tool_result","content":"main.go"}]},"uuid":"u7","timestamp":"2026-10-20T10:00:07.000Z","toolUseResult":{"filenames":["main.go"],"numFiles":1},` + common + `}`,
	}
	data := []byte(strings.Join(lines, "\n") + "\n")
	path := writeTemp(t, data)
	s := newTestSource(t, subagentTranscript(path, testNaming(nil)))
	s.Ended()
	events := drain(t, s)
	want := []string{kindOpen, kindRecords, kindRecords, kindConfig, kindRecords, kindRecords, kindRecords, kindRecords, kindSpawned, kindRecords, kindClose}
	if got := kinds(events); !slices.Equal(got, want) {
		t.Fatalf("kinds:\ngot  %v\nwant %v", got, want)
	}
	r := decodeRecords(t, events[7])
	if len(r) != 1 || r[0].Op != transcript.OpResult || r[0].ID != "msg_A" || r[0].ToolUseID != "toolu_A1" {
		t.Fatalf("late result records %+v, want one result for msg_A's toolu_A1", r)
	}
	if got, want := string(events[8].Body), `{"childSessionId":"parent/a5e6f7a8b9c0d1e2f","toolCallId":"toolu_A1","name":"tool Agent","task":"Late launch"}`; got != want {
		t.Fatalf("spawn %s, want %s", got, want)
	}
	for n := int64(1); n <= int64(len(events)); n++ {
		if err := s.ResetTo(n); err != nil {
			t.Fatalf("ResetTo(%d): %v", n, err)
		}
		requireSameEvents(t, drain(t, s), events[n-1:])
	}
	// The fold still equals Convert, with the agent ID on the earlier message.
	conv, err := transcript.Convert(data, foldOpts)
	if err != nil {
		t.Fatal(err)
	}
	f := transcript.NewFolder(foldOpts)
	for _, e := range events[1 : len(events)-1] {
		if e.Kind == kindRecords {
			if _, err := f.Apply(decodeRecords(t, e)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := f.Lines(); !bytes.Equal(got, conv) || !bytes.Contains(conv, []byte(`"agent":{"id":"a5e6f7a8b9c0d1e2f"}`)) {
		t.Fatalf("fold differs from Convert or lacks the agent ID:\ngot  %s\nwant %s", got, conv)
	}
}

// childCallLines are three tool calls, each in its own message with its
// result inlined: the first two name agent childA (a spawn, then an
// interaction with it), the third agent childB.
func childCallLines() [][]transcript.Record {
	call := func(msg, id, agent string) []transcript.Record {
		content := json.RawMessage(`[{"type":"tool_use","id":"` + id + `","name":"task","input":{"description":"` + id + `"},"result":{"output":"","status":"success","agent":{"id":"` + agent + `"}}}]`)
		return []transcript.Record{{Op: transcript.OpMessage, ID: msg, Role: transcript.TypeAssistant, Content: content}}
	}
	return [][]transcript.Record{
		call("m1", "call_1", "childA"),
		call("m2", "call_2", "childA"),
		call("m3", "call_3", "childB"),
	}
}

func childCallTranscript(t *testing.T, onePerChild bool) Transcript {
	t.Helper()
	lines := childCallLines()
	naming := testNaming(nil)
	naming.OnePerChild = onePerChild
	tr := subagentTranscript(writeTemp(t, []byte(strings.Repeat("{}\n", len(lines)))), naming)
	tr.NewAdapter = func() Adapter { return &recordsAdapter{lines: lines} }
	return tr
}

func spawnBodies(events []livestream.Event) []string {
	var bodies []string
	for _, e := range events {
		if e.Kind == kindSpawned {
			bodies = append(bodies, string(e.Body))
		}
	}
	return bodies
}

// With OnePerChild, a child is spawned by the first tool call naming it;
// later calls naming it send nothing, and a replay from line 1 sends the
// same.
func TestSubagentOnePerChild(t *testing.T) {
	s := newTestSource(t, childCallTranscript(t, true))
	s.Ended()
	events := drain(t, s)
	want := []string{
		`{"childSessionId":"parent/childA","toolCallId":"call_1","name":"tool task","task":"call_1"}`,
		`{"childSessionId":"parent/childB","toolCallId":"call_3","name":"tool task","task":"call_3"}`,
	}
	if got := spawnBodies(events); !slices.Equal(got, want) {
		t.Fatalf("spawns:\ngot  %v\nwant %v", got, want)
	}
	for n := int64(1); n <= int64(len(events)); n++ {
		if err := s.ResetTo(n); err != nil {
			t.Fatalf("ResetTo(%d): %v", n, err)
		}
		requireSameEvents(t, drain(t, s), events[n-1:])
	}
	fresh := newTestSource(t, childCallTranscript(t, true))
	fresh.Ended()
	requireSameEvents(t, drain(t, fresh), events)
}

// Without OnePerChild (Claude, OpenCode), every tool call naming a child
// sends its own subagent.spawned.
func TestSubagentEveryCallNamingAChildSpawns(t *testing.T) {
	events := drain(t, newTestSource(t, childCallTranscript(t, false)))
	want := []string{
		`{"childSessionId":"parent/childA","toolCallId":"call_1","name":"tool task","task":"call_1"}`,
		`{"childSessionId":"parent/childA","toolCallId":"call_2","name":"tool task","task":"call_2"}`,
		`{"childSessionId":"parent/childB","toolCallId":"call_3","name":"tool task","task":"call_3"}`,
	}
	if got := spawnBodies(events); !slices.Equal(got, want) {
		t.Fatalf("spawns:\ngot  %v\nwant %v", got, want)
	}
}

// The children remembered are bounded: past maxToolCalls the oldest is
// forgotten, and a call naming it again spawns it again.
func TestSubagentOnePerChildForgetsTheOldest(t *testing.T) {
	naming := &SubagentNaming{ChildSessionID: func(id string) string { return id }, OnePerChild: true}
	p := newSpawns(naming)
	call := func(id, agent string) []json.RawMessage {
		content := json.RawMessage(`[{"type":"tool_use","id":"` + id + `","name":"t","input":{},"result":{"agent":{"id":"` + agent + `"}}}]`)
		return p.feed([]transcript.Record{{Op: transcript.OpMessage, ID: "m" + id, Content: content}})
	}
	for i := range maxToolCalls {
		if got := call("c"+strconv.Itoa(i), "a"+strconv.Itoa(i)); len(got) != 1 {
			t.Fatalf("child %d: %d bodies, want 1", i, len(got))
		}
	}
	if got := call("again1", "a1"); len(got) != 0 {
		t.Fatalf("a remembered child spawned again: %s", got)
	}
	if got := call("new", "aNew"); len(got) != 1 {
		t.Fatalf("a new child: %d bodies, want 1", len(got))
	}
	if got := call("again0", "a0"); len(got) != 1 {
		t.Fatalf("the forgotten oldest child: %d bodies, want 1", len(got))
	}
}
