package opencode

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"
)

// testChild and testChild2 are subagent sessions of testID's.
const (
	testChild  = "ses_c1"
	testChild2 = "ses_c2"
)

// statusCompleted is a tool part's state once it finished.
const statusCompleted = "completed"

// taskPart is a task call (OpenCode 1's shape) of part ID part naming
// subagent child, in status.
func taskPart(part, child, status string) string {
	return `{"id":"` + part + `","type":"tool","callID":"call_` + part + `","tool":"task","state":{"status":"` + status +
		`","input":{"subagent_type":"general","description":"child work","prompt":"go"},"metadata":{"sessionId":"` + child + `"}}}`
}

// exportOf is an OpenCode 1 export of session id, whose info.parentID is
// parent ("" for none): a user prompt, then (with parts) an assistant
// message holding them, completed or not.
func exportOf(id, parent string, completed bool, parts ...string) string {
	info := `{"info":{"id":"` + id + `","directory":"/repo","title":"t"`
	if parent != "" {
		info += `,"parentID":"` + parent + `"`
	}
	msgs := []string{`{"info":{"id":"msg_u1","sessionID":"` + id + `","role":"user","time":{"created":1700000000000}},"parts":[{"id":"prt_u1","type":"text","text":"go"}]}`}
	if len(parts) > 0 {
		tm := `{"created":1700000001000}`
		if completed {
			tm = `{"created":1700000001000,"completed":1700000002000}`
		}
		msgs = append(msgs, `{"info":{"id":"msg_a1","sessionID":"`+id+`","role":"assistant","time":`+tm+`,"modelID":"m","providerID":"p"},"parts":[`+strings.Join(parts, ",")+`]}`)
	}
	return info + `},"messages":[` + strings.Join(msgs, ",") + `]}`
}

// exportV2Of is the OpenCode 2 shape of a session whose one assistant
// message launches child through the subagent tool, in status.
func exportV2Of(id, parent, child, status string) string {
	return `{"info":{"id":"` + id + `","parentID":"` + parent + `","location":{"directory":"/repo"}},"messages":[
 {"id":"msg_u1","type":"user","text":"go","files":[],"time":{"created":1700000000000}},
 {"id":"msg_a1","type":"assistant","agent":"build","model":{"id":"m","providerID":"p"},"time":{"created":1700000001000},
  "content":[{"type":"tool","id":"call_s1","name":"subagent","state":{"status":"` + status + `","input":{"agent":"general","description":"child work","prompt":"go"},"metadata":{"sessionID":"` + child + `"}},"time":{"created":1700000001100}}]}
]}`
}

func snapshotLines(t *testing.T, export string) [][]byte {
	t.Helper()
	lines, err := transcript.OpenCodeSnapshotLines([]byte(export))
	if err != nil {
		t.Fatal(err)
	}
	return lines
}

// A task call names its subagent in any status, in OpenCode 1's shape and
// in OpenCode 2's (normalized: subagent is task, sessionID is sessionId).
func TestLaunches(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, export string
		want         []launch
	}{
		{"1.x running", exportOf(testID, "", false, taskPart("prt_t1", testChild, "running")), []launch{{"prt_t1", testChild, "running"}}},
		{"1.x pending and completed", exportOf(testID, "", true, taskPart("prt_t1", testChild, "pending"), taskPart("prt_t2", testChild2, "completed")),
			[]launch{{"prt_t1", testChild, "pending"}, {"prt_t2", testChild2, "completed"}}},
		{"2.x running", exportV2Of(testID, "", testChild, "running"), []launch{{"msg_a1-0", testChild, "running"}}},
		{"no task", exportOf(testID, "", true, `{"id":"prt_b","type":"tool","callID":"c","tool":"bash","state":{"status":"completed","metadata":{"sessionId":"ses_x"}}}`), nil},
		{"task without a session", exportOf(testID, "", false, `{"id":"prt_t","type":"tool","callID":"c","tool":"task","state":{"status":"pending"}}`), nil},
	} {
		if got := launches(snapshotLines(t, tt.export)); !slices.Equal(got, tt.want) {
			t.Errorf("%s: launches = %+v, want %+v", tt.name, got, tt.want)
		}
	}
	for status, want := range map[string]bool{statusPending: true, statusRunning: true, "completed": false, "error": false} {
		if got := (launch{status: status}).running(); got != want {
			t.Errorf("a %s call running() = %v, want %v", status, got, want)
		}
	}
}

// Work not done: a last message from the user, an assistant message not
// completed, or a tool part pending or running anywhere.
func TestUnfinished(t *testing.T) {
	t.Parallel()
	bash := func(status string) string {
		return `{"id":"prt_b","type":"tool","callID":"c","tool":"bash","state":{"status":"` + status + `","input":{"command":"ls"}}}`
	}
	for _, tt := range []struct {
		name, export string
		want         bool
	}{
		{"only the prompt", exportOf(testID, "", false), true},
		{"reply not completed", exportOf(testID, "", false, `{"id":"prt_t","type":"text","text":"hi"}`), true},
		{"reply completed", exportOf(testID, "", true, `{"id":"prt_t","type":"text","text":"hi"}`), false},
		{"a tool running in a completed reply", exportOf(testID, "", true, bash("running")), true},
		{"tools done", exportOf(testID, "", true, bash("completed")), false},
		// No message yet (a background call done before the subagent
		// wrote one): its work is still to come.
		{"empty", `{"info":{"id":"` + testID + `"},"messages":[]}`, true},
	} {
		if got := unfinished(snapshotLines(t, tt.export)); got != tt.want {
			t.Errorf("%s: unfinished = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestExportParent(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ export, want string }{
		{exportOf(testChild, testID, false), testID},
		{exportV2Of(testChild, testID, "ses_g1", "running"), testID},
		{exportOf(testChild, "", false), ""},
	} {
		if got, err := exportParent([]byte(tt.export)); err != nil || got != tt.want {
			t.Errorf("exportParent(%.60s…) = %q, %v; want %q", tt.export, got, err, tt.want)
		}
	}
	// One it can't read is an error, never "no parent" (which refuses the
	// subagent for good).
	for _, bad := range []string{"not json", exportOf(testChild, testID, false)[:40], ""} {
		if got, err := exportParent([]byte(bad)); err == nil {
			t.Errorf("exportParent(%q) = %q, no error", bad, got)
		}
	}
}

// A subagent's stream ID is root:agent:child, for an OpenCode ID that keeps
// it within entire-api's 128 characters; launcherOf reads it back.
func TestChildStreamID(t *testing.T) {
	t.Parallel()
	long := "ses_" + strings.Repeat("a", 100) // valid: ValidID takes up to 100
	for _, tt := range []struct {
		root, child string
		ok          bool
	}{
		{testID, testChild, true},
		{testID, "../x", false},
		{testID, testChild + "\x1b[2J", false},
		{testID, long, true},    // 120 characters
		{long, long, false},     // 215: past entire-api's 128
		{testID, testID, false}, // a session is not its own subagent
	} {
		id, ok := childStreamID(tt.root, tt.child)
		if ok != tt.ok {
			t.Errorf("childStreamID(%q) ok = %v, want %v", tt.child, ok, tt.ok)
		}
		if ok && id != tt.root+":agent:"+tt.child {
			t.Errorf("childStreamID(%q) = %q", tt.child, id)
		}
	}
	for _, tt := range []struct {
		stream, launcher string
		ok               bool
	}{
		{testID, testID, true},
		{testID + ":agent:" + testChild, testChild, true},
		{"ses_other:agent:ses_c1", "", false},
		{testID + ":agent:../x", "", false},
		{testID + ":agent:" + testID, "", false},
		{"", "", false},
	} {
		if l, ok := launcherOf(testID, tt.stream); l != tt.launcher || ok != tt.ok {
			t.Errorf("launcherOf(%q) = %q, %v, want %q, %v", tt.stream, l, ok, tt.launcher, tt.ok)
		}
	}
	if _, ok := launcherOf(long, long+":agent:"+long); ok {
		t.Error("launcherOf took a stream ID past 128 characters")
	}
}

// The naming streams every launch as the root's child (nested ones too)
// and describes a task call by its subagent type and description.
func TestSubagentNaming(t *testing.T) {
	t.Parallel()
	n := subagentNaming(testID)
	if got := n.ChildSessionID(testChild); got != testID+":agent:"+testChild {
		t.Errorf("ChildSessionID = %q", got)
	}
	if got := n.ChildSessionID("../x"); got != "" {
		t.Errorf("ChildSessionID of an invalid ID = %q, want none", got)
	}
	name, task := n.Describe("task", json.RawMessage(`{"subagent_type":"general","description":"child work","prompt":"go"}`))
	if name != "general" || task != "child work" {
		t.Errorf("Describe = %q, %q", name, task)
	}
	name, task = n.Describe("task", json.RawMessage(`{"prompt":"first line\nsecond"}`))
	if name != "task" || task != "first line" {
		t.Errorf("Describe without a type or description = %q, %q", name, task)
	}
	// A long prompt is cut at maxTaskRunes, whole runes kept.
	_, task = n.Describe("task", json.RawMessage(`{"prompt":"`+strings.Repeat("é", 300)+`"}`))
	if want := strings.Repeat("é", maxTaskRunes-1) + "…"; task != want {
		t.Errorf("Describe of a 300-rune prompt = %q (%d bytes), want %d runes of é and …", task, len(task), maxTaskRunes-1)
	}
}
