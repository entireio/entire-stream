package devin

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

// recorded is a session recorded from Devin CLI 3000.18.13.
type recorded struct {
	ID    string `json:"id"`
	Head  *int64 `json:"main_chain_id"`
	Nodes []struct {
		ID      int64           `json:"node_id"`
		Parent  *int64          `json:"parent_node_id"`
		Created int64           `json:"created_at"`
		Message json.RawMessage `json:"chat_message"`
	} `json:"nodes"`
}

func fixture(t *testing.T, name string) recorded {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	var r recorded
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r recorded) rows() []row {
	out := make([]row, 0, len(r.Nodes))
	for _, n := range r.Nodes {
		out = append(out, row{node{id: n.ID, message: n.Message}, n.Parent})
	}
	return out
}

// row is a node and its parent.
type row struct {
	node

	parent *int64
}

func forestOf(rows []row) forest {
	f := forest{parents: map[int64]*int64{}, summaries: summaries{}}
	byID := map[int64]node{}
	for _, r := range rows {
		f.parents[r.id], byID[r.id] = r.parent, r.node
		if r.summarizedFrom != nil {
			f.summaries[r.messageID()] = *r.summarizedFrom
		}
	}
	f.load = func(id int64) (node, error) { return byID[id], nil }
	return f
}

// shown is a conversation's snapshots; every message must be there.
func shown(t *testing.T, rows []row, head *int64) []snapshot {
	t.Helper()
	messages, whole, err := forestOf(rows).conversation(head)
	if err != nil {
		t.Fatal(err)
	}
	s, missing := snapshots(messages)
	if !whole || missing {
		t.Error("the conversation is incomplete")
	}
	return s
}

func logOf(t *testing.T, s []snapshot) []byte {
	t.Helper()
	var b bytes.Buffer
	for _, m := range s {
		line, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(append(line, '\n'))
	}
	return b.Bytes()
}

// foldedLine is what these tests read of a transcript line.
type foldedLine struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Model   string `json:"model"`
	Input   int64  `json:"input_tokens"`
	Output  int64  `json:"output_tokens"`
	Cached  int64  `json:"cache_read_tokens"`
	Content []struct {
		Type   string                 `json:"type"`
		Text   string                 `json:"text"`
		ID     string                 `json:"id"`
		Name   string                 `json:"name"`
		Result *transcript.ToolResult `json:"result"`
	} `json:"content"`
}

func fold(t *testing.T, records []transcript.Record) []foldedLine {
	t.Helper()
	data, err := transcript.Fold(records, transcript.Options{Agent: "devin"})
	if err != nil {
		t.Fatal(err)
	}
	var out []foldedLine
	for line := range bytes.Lines(data) {
		var l foldedLine
		if err := json.Unmarshal(line, &l); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		out = append(out, l)
	}
	return out
}

// say is a folded transcript, one word or call a line.
func say(lines []foldedLine) string {
	var out []string
	for _, l := range lines {
		for _, b := range l.Content {
			switch {
			case b.Type != transcript.ContentTypeToolUse:
				out = append(out, l.Type+": "+b.Text)
			case b.Result == nil:
				out = append(out, b.Name+" running")
			default:
				s := b.Name + " " + b.Result.Status
				if b.Result.ExitCode != nil {
					s += " " + strconv.Itoa(*b.Result.ExitCode)
				}
				out = append(out, s)
			}
		}
	}
	return strings.Join(out, "\n")
}

const (
	firstTurn = `user: Create hello.txt containing PROBE-ONE, then run 'cat hello.txt' in the shell. Reply PROBE-DONE-ONE.
write success
exec success 0
assistant: PROBE-DONE-ONE`
	secondTurn = `
user: Edit a.txt so it says PROBE-TWO. Reply PROBE-DONE-TWO.
exec success 0
read success
edit success
assistant: PROBE-DONE-TWO`
)

func TestRecordedSession(t *testing.T) {
	t.Parallel()
	r := fixture(t, "first-turn.json")
	log := logOf(t, shown(t, r.rows(), r.Head))
	if bytes.Contains(log, []byte("SYSTEM-PROMPT")) || bytes.Contains(log, []byte("Simple task.")) {
		t.Errorf("the log holds Devin's prompt or its thinking:\n%s", log)
	}
	got := fold(t, newAdapter().Feed(log))
	if s := say(got); s != firstTurn {
		t.Errorf("first turn:\n%s\nwant\n%s", s, firstTurn)
	}
	call := got[1]
	if call.Model != "swe-2-flash-medium" || call.Input != 2853 || call.Output != 62 || call.Cached != 13440 {
		t.Errorf("usage of the first call: %+v", call)
	}
}

// A resume stores the conversation again under new rows: only what is new
// is sent.
func TestResumedSessionSendsOnlyNewMessages(t *testing.T) {
	t.Parallel()
	first, resumed := fixture(t, "first-turn.json"), fixture(t, "resumed.json")
	a := newAdapter()
	records := a.Feed(logOf(t, shown(t, first.rows(), first.Head)))
	more := a.Feed(logOf(t, shown(t, resumed.rows(), resumed.Head)))
	if len(more) != 5 {
		t.Errorf("the resume sent %d records, want the second turn's 5", len(more))
	}
	if s := say(fold(t, append(records, more...))); s != firstTurn+secondTurn {
		t.Errorf("both turns:\n%s", s)
	}
}

func msg(id int64, parent int64, message string) row {
	r := row{node: node{id: id, message: []byte(message)}}
	if parent >= 0 {
		r.parent = &parent
	}
	return r
}

func userMessage(id, text string) string {
	return `{"message_id":"` + id + `","role":"user","content":"` + text + `","metadata":{"is_user_input":true,"created_at":"2026-12-27T01:11:56Z"}}`
}

func TestAdapterResultsAndDrops(t *testing.T) {
	t.Parallel()
	const (
		call   = `{"message_id":"a","role":"assistant","content":[{"type":"text","text":"ok"}],"tool_calls":[{"id":"c","name":"exec","arguments":{"command":"false"}}]}`
		failed = `{"message_id":"r","role":"tool","tool_call_id":"c","content":"Output from command in shell 1:\n\nExit code: 0\n\nExit code: 1"}`
	)
	head := func(n int64) *int64 { return &n }
	nodes := []row{msg(1, -1, userMessage("u", "go")), msg(2, 1, call), msg(3, 2, failed), msg(4, 1, userMessage("v", "other"))}
	a := newAdapter()
	records := a.Feed(logOf(t, shown(t, nodes, head(2))))
	if s := say(fold(t, records)); s != "user: go\nassistant: ok\nexec running" {
		t.Errorf("running:\n%s", s)
	}
	records = append(records, a.Feed(logOf(t, shown(t, nodes, head(3))))...)
	done := "user: go\nassistant: ok\nexec error 1"
	if s := say(fold(t, records)); s != done {
		t.Errorf("done:\n%s", s)
	}
	drop := []byte(`{"entireStreamDrop":"a"}` + "\n")
	records = append(records, a.Feed(drop)...)
	if s := say(fold(t, records)); s != "user: go" {
		t.Errorf("dropped:\n%s", s)
	}
	if again := a.Feed(drop); len(again) != 0 {
		t.Errorf("a second drop sent %v", again)
	}
	records = append(records, a.Feed(logOf(t, shown(t, nodes, head(3))))...)
	if s := say(fold(t, records)); s != done {
		t.Errorf("restored:\n%s", s)
	}
	for _, line := range []string{"", "\n", "null\n", "[]\n", `{"id":"x","role":"system","text":"no"}` + "\n", `{"role":"user","text":"no"}` + "\n"} {
		if r := a.Feed([]byte(line)); len(r) != 0 {
			t.Errorf("%q sent %v", line, r)
		}
	}
}

func TestSnapshots(t *testing.T) {
	t.Parallel()
	failed := false
	for name, tc := range map[string]struct {
		tool    string
		text    string
		success *bool
		status  string
		code    int // -1: none
	}{
		"exit 0":            {shellTool, "Output from command in shell x:\nhi\n\nExit code: 0", nil, transcript.ToolStatusSuccess, 0},
		"exit 2":            {shellTool, "Output from command in shell x:\n\nExit code: 2", nil, transcript.ToolStatusError, 2},
		"still running":     {shellTool, "Output from command in shell x:\nExit code: 1\nmore", nil, transcript.ToolStatusSuccess, -1},
		"a file saying so":  {"read", "Output from command in shell x:\n\nExit code: 1", nil, transcript.ToolStatusSuccess, -1},
		"Devin says failed": {"read", "no such file", &failed, transcript.ToolStatusError, -1},
	} {
		r := toolResult(tc.tool, tc.text, tc.success)
		code := -1
		if r.ExitCode != nil {
			code = *r.ExitCode
		}
		if r.Status != tc.status || code != tc.code || r.Output != tc.text {
			t.Errorf("%s: %+v (exit %d)", name, r, code)
		}
	}

	const noID = `{"role":"user","content":"again","metadata":{"is_user_input":true}}`
	got, missing := snapshots([]node{
		{message: []byte(noID)},
		{message: []byte(noID)},
		{message: []byte(`{"message_id":"n","role":"user","content":"not typed","metadata":{"is_user_input":null}}`)},
		{message: []byte(`{"message_id":"o","role":"tool","tool_call_id":"none","content":"orphan"}`)},
		{message: []byte(`{`)},
	})
	if len(got) != 3 || !got[2].hidden || !missing {
		t.Fatalf("snapshots: %+v, missing %v; the last message can't be read", got, missing)
	}
	for name, tc := range map[string]struct {
		first   string
		missing bool
	}{
		"a prompt":                 {userMessage("a", "hi"), false},
		"a summary of what's gone": {`{"message_id":"s","role":"user","content":"summary"}`, true},
		"an image alone":           {userMessage("i", ""), false},
	} {
		system := node{message: []byte(`{"message_id":"p","role":"system","content":"prompt"}`)}
		if _, missing := snapshots([]node{system, {message: []byte(tc.first)}}); missing != tc.missing {
			t.Errorf("starting with %s: missing %v", name, missing)
		}
	}
	if got[0].ID == "" || got[1].ID != got[0].ID+"-2" {
		t.Errorf("made-up IDs: %q, %q", got[0].ID, got[1].ID)
	}
}

func TestConversation(t *testing.T) {
	t.Parallel()
	at := func(n int64) *int64 { return &n }
	ids := func(messages []node) (out []string) {
		for _, m := range messages {
			out = append(out, m.messageID())
		}
		return out
	}
	summary := msg(10, -1, `{"message_id":"sum","role":"user"}`)
	summary.summarizedFrom = at(3)
	nodes := []row{
		msg(1, -1, userMessage("a", "1")), msg(2, 1, userMessage("b", "2")), msg(3, 2, userMessage("c", "3")),
		msg(4, 1, userMessage("left", "abandoned")),
		// The new chain keeps c, and stores the summary again.
		summary, msg(11, 10, userMessage("c", "3 again")), msg(12, 11, userMessage("d", "4")),
		msg(20, -1, `{"message_id":"sum","role":"user"}`), msg(21, 20, userMessage("e", "5")),
		msg(30, 99, userMessage("cut", "its parent is gone")),
		msg(40, 41, userMessage("x", "")), msg(41, 40, userMessage("y", "")),
	}
	for _, tc := range []struct {
		name  string
		head  *int64
		want  []string
		whole bool
	}{
		{"no messages yet", nil, nil, true},
		{"one chain", at(3), []string{"a", "b", "c"}, true},
		{"a branch", at(4), []string{"a", "left"}, true},
		{"compacted", at(12), []string{"a", "b", "c", "sum", "d"}, true},
		{"compacted, stored again", at(21), []string{"a", "b", "c", "sum", "e"}, true},
		{"rows missing", at(30), []string{"cut"}, false},
		{"unknown head", at(77), nil, false},
		{"a cycle", at(40), []string{"y", "x"}, true},
	} {
		got, whole, err := forestOf(nodes).conversation(tc.head)
		if err != nil || !slices.Equal(ids(got), tc.want) || whole != tc.whole {
			t.Errorf("%s: %v, whole %v; want %v, %v", tc.name, ids(got), whole, tc.want, tc.whole)
		}
	}
	if got, _, err := forestOf(nodes).conversation(at(12)); err != nil || !strings.Contains(string(got[2].message), "again") {
		t.Errorf("c is not as last stored: %s", got[2].message)
	}
}
