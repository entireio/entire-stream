package codex

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The threads of the subagent fixture (testdata/subagent): the parent's
// and the subagent it spawned.
const (
	fixtureParent = "01a26238-b053-7861-bdc3-2f2d95f71ffa"
	fixtureChild  = "01a26238-b1ac-7850-a462-e9da3323d942"
)

// Codex's spawn tools: the response path's function call and the item
// path's collab tool call.
const (
	spawnTool     = "spawn_agent"
	itemSpawnTool = "spawnAgent"
)

// fixtureLines are the lines of testdata/subagent/<name>, without their
// newlines.
func fixtureLines(t *testing.T, name string) [][]byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "subagent", name))
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n"))
}

// fixtureSpawnLine is the parent fixture's SubAgentActivity started line.
func fixtureSpawnLine(t *testing.T) []byte {
	t.Helper()
	for _, l := range fixtureLines(t, "parent.jsonl") {
		if bytes.Contains(l, []byte(`"SubAgentActivity"`)) && bytes.Contains(l, []byte(`"kind":"started"`)) {
			return l
		}
	}
	t.Fatal("the parent fixture has no SubAgentActivity started line")
	return nil
}

func threadsOf(spawns []spawn) []string {
	var out []string
	for _, s := range spawns {
		out = append(out, s.thread)
	}
	return out
}

func TestChildSessionID(t *testing.T) {
	t.Parallel()
	if got, want := childSessionID(threadA, threadB), threadA+":agent:"+threadB; got != want {
		t.Errorf("childSessionID = %q, want %q", got, want)
	}
	long := strings.Repeat("r", 128-len(":agent:")-36+1)
	for _, c := range []struct{ name, root, thread string }{
		{"not an ID", threadA, "../" + threadB},
		{"upper case", threadA, strings.ToUpper(threadB)},
		{"empty", threadA, ""},
		{"itself", threadA, threadA},
		{"over 128 bytes", long, threadB},
	} {
		if got := childSessionID(c.root, c.thread); got != "" {
			t.Errorf("%s: childSessionID = %q, want none", c.name, got)
		}
	}
	if got := childSessionID(long[1:], threadB); len(got) != 128 {
		t.Errorf("a 128-byte ID: childSessionID = %q", got)
	}
}

func TestSubagentNaming(t *testing.T) {
	t.Parallel()
	n := subagentNaming(threadA)
	if got := n.ChildSessionID(threadB); got != threadA+":agent:"+threadB {
		t.Errorf("ChildSessionID = %q", got)
	}
	if got := n.ChildSessionID("not-an-id"); got != "" {
		t.Errorf("ChildSessionID(not an ID) = %q, want none", got)
	}
	for _, c := range []struct {
		tool, input, name string
	}{
		// The fixture's spawn_agent arguments: the message never shows.
		{spawnTool, `{"task_name":"contract_child","message":"Reply contract-subagent-marker","fork_turns":"none"}`, "contract_child"},
		{spawnTool, `{"task_name":"  padded  ","agent_path":"/root/x"}`, "padded"},
		// The item path's spawn_agent input.
		{spawnTool, `{"agent_path":"/root/contract_child"}`, "/root/contract_child"},
		{itemSpawnTool, `{}`, itemSpawnTool},
		{spawnTool, `{"task_name":7}`, spawnTool},
		{spawnTool, `not json`, spawnTool},
		{"exec_command", `{"cmd":"ls"}`, "exec_command"},
	} {
		name, task := n.Describe(c.tool, json.RawMessage(c.input))
		if name != c.name || task != "" {
			t.Errorf("Describe(%s, %s) = %q, %q; want %q, no task", c.tool, c.input, name, task, c.name)
		}
	}
}

func TestSpawnedThreadsFromTheFixture(t *testing.T) {
	t.Parallel()
	var got []string
	for _, l := range fixtureLines(t, "parent.jsonl") {
		got = append(got, threadsOf(spawnedThreads(l))...)
	}
	if !slices.Equal(got, []string{fixtureChild}) {
		t.Errorf("the parent's spawned threads = %v, want [%s]", got, fixtureChild)
	}
	for i, l := range fixtureLines(t, "child.jsonl") {
		if s := spawnedThreads(l); s != nil {
			t.Errorf("the child's line %d names %v", i+1, s)
		}
	}
	s := spawnedThreads(fixtureSpawnLine(t))
	if want := time.Date(2026, 12, 10, 23, 10, 12, 426e6, time.UTC); len(s) != 1 || !s[0].at.Equal(want) {
		t.Errorf("spawn = %+v, want at %v", s, want)
	}
}

func TestSpawnedThreadsNamesNothingElse(t *testing.T) {
	t.Parallel()
	line := string(fixtureSpawnLine(t))
	quoted, err := json.Marshal(line)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, line string }{
		{"completed", strings.Replace(line, `"kind":"started"`, `"kind":"completed"`, 1)},
		{"another item", strings.Replace(line, `"type":"SubAgentActivity"`, `"type":"CollabAgentToolCall"`, 1)},
		{"another event", strings.Replace(line, `"type":"item_completed"`, `"type":"item_started"`, 1)},
		{"another line type", strings.Replace(line, `"type":"event_msg"`, `"type":"response_item"`, 1)},
		{"invalid ID", strings.Replace(line, fixtureChild, "../"+fixtureChild[3:], 1)},
		{"upper-case ID", strings.Replace(line, fixtureChild, strings.ToUpper(fixtureChild), 1)},
		{"no ID", strings.Replace(line, `"agent_thread_id":"`+fixtureChild+`",`, "", 1)},
		{"quoted in a message", `{"timestamp":"2026-12-10T23:10:12.426Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":` + string(quoted) + `}]}}`},
		{"quoted in an event", `{"type":"event_msg","payload":{"type":"agent_message","message":` + string(quoted) + `}}`},
		{"nested in another field", `{"type":"event_msg","payload":{"type":"other","inner":` + line + `}}`},
		{"truncated", line[:len(line)-1]},
	} {
		if s := spawnedThreads([]byte(c.line)); s != nil {
			t.Errorf("%s: spawnedThreads = %v, want none", c.name, s)
		}
	}
	// Without a timestamp the thread is still named, at an unknown time.
	if s := spawnedThreads([]byte(strings.Replace(line, `"timestamp":"2026-12-10T23:10:12.426Z",`, "", 1))); len(s) != 1 || !s[0].at.IsZero() {
		t.Errorf("no timestamp: spawnedThreads = %+v", s)
	}
}

// scanFile is a spawnScan's file in a temp folder.
type scanFile struct {
	t    *testing.T
	path string
}

func newScanFile(t *testing.T) scanFile {
	t.Helper()
	return scanFile{t: t, path: filepath.Join(t.TempDir(), "rollout.jsonl")}
}

func (f scanFile) write(content string) {
	f.t.Helper()
	if err := os.WriteFile(f.path, []byte(content), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f scanFile) appendText(content string) {
	f.t.Helper()
	w, err := os.OpenFile(f.path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		f.t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.WriteString(content); err != nil {
		f.t.Fatal(err)
	}
}

func (f scanFile) open() (*os.File, error) { return os.Open(f.path) }

// scan runs s on f and returns the threads it found new.
func (f scanFile) scan(s *spawnScan) []string {
	f.t.Helper()
	got, err := s.update(f.open)
	if err != nil {
		f.t.Fatal(err)
	}
	return threadsOf(got)
}

// spawnLineOf is the fixture's spawn line naming thread instead.
func spawnLineOf(t *testing.T, thread string) string {
	t.Helper()
	return strings.Replace(string(fixtureSpawnLine(t)), fixtureChild, thread, 1) + "\n"
}

func TestSpawnScan(t *testing.T) {
	t.Parallel()
	f := newScanFile(t)
	parent := fixtureLines(t, "parent.jsonl")
	f.write(string(bytes.Join(parent[:10], []byte("\n"))) + "\n")
	var s spawnScan
	if got := f.scan(&s); got != nil {
		t.Fatalf("before the spawn: %v", got)
	}
	// The spawn line half written: nothing until its newline.
	spawnLine := spawnLineOf(t, threadA)
	f.appendText(spawnLine[:40])
	if got := f.scan(&s); got != nil {
		t.Fatalf("a partial line: %v", got)
	}
	f.appendText(spawnLine[40:])
	if got := f.scan(&s); !slices.Equal(got, []string{threadA}) {
		t.Fatalf("the spawn line: %v, want [%s]", got, threadA)
	}
	if got := f.scan(&s); got != nil {
		t.Fatalf("nothing new: %v", got)
	}
	// Two more, the same thread restated once: in order, each once.
	f.appendText(spawnLineOf(t, threadB) + spawnLine + spawnLineOf(t, threadC))
	if got := f.scan(&s); !slices.Equal(got, []string{threadB, threadC}) {
		t.Fatalf("more spawns: %v", got)
	}
}

func TestSpawnScanSkipsALongLine(t *testing.T) {
	t.Parallel()
	f := newScanFile(t)
	// A line over 1 MiB naming a spawn itself (padding in an unread
	// field), then an ordinary spawn line.
	long := strings.Replace(spawnLineOf(t, threadA), `"ordinal":15,`, `"pad":"`+strings.Repeat("x", maxSpawnLine)+`",`, 1)
	f.write(long + spawnLineOf(t, threadB))
	var s spawnScan
	if got := f.scan(&s); !slices.Equal(got, []string{threadB}) {
		t.Fatalf("got %v, want only [%s]", got, threadB)
	}
	// One of just the bound, its newline included, is read.
	base := strings.Replace(spawnLineOf(t, threadC), `"ordinal":15,`, `"pad":"",`, 1)
	within := strings.Replace(base, `"pad":"",`, `"pad":"`+strings.Repeat("x", maxSpawnLine-len(base))+`",`, 1)
	if len(within) != maxSpawnLine {
		t.Fatalf("within is %d bytes, want %d", len(within), maxSpawnLine)
	}
	f.appendText(within)
	if got := f.scan(&s); !slices.Equal(got, []string{threadC}) {
		t.Fatalf("got %v, want [%s]", got, threadC)
	}
}

func TestSpawnScanRereadsARewrittenFile(t *testing.T) {
	t.Parallel()
	f := newScanFile(t)
	other := `{"type":"event_msg","payload":{"type":"task_started"}}` + "\n"
	f.write(strings.Repeat(other, 40) + spawnLineOf(t, threadA))
	var s spawnScan
	if got := f.scan(&s); !slices.Equal(got, []string{threadA}) {
		t.Fatalf("got %v", got)
	}
	// Rewritten shorter: read from its start; a thread already named
	// isn't new.
	f.write(spawnLineOf(t, threadA) + spawnLineOf(t, threadB))
	if got := f.scan(&s); !slices.Equal(got, []string{threadB}) {
		t.Fatalf("after the rewrite: %v, want [%s]", got, threadB)
	}
}

func TestSpawnScanOpenError(t *testing.T) {
	t.Parallel()
	f := newScanFile(t) // never written
	var s spawnScan
	if _, err := s.update(f.open); err == nil {
		t.Fatal("no error for a missing file")
	}
}
