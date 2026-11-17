package sessionsource

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// editsFixture is a synthetic, Claude-shaped transcript launched in
// /work/repo/sub: a Write, a failed Edit and a successful one of a relative
// path, then a MultiEdit outside the checkout, a NotebookEdit and a Read in
// one message, with one result per line.
const editsFixture = "testdata/claude_edits.jsonl"

const (
	filePathField = "file_path"
	linkedRoot    = "/tmp/repo"
)

// osPath is p, a test path written with slashes, as this OS spells it:
// an absolute one (/r/a.go) is on drive C: on Windows (C:\r\a.go), where
// /r is not absolute, so every test places the same paths on every OS.
func osPath(p string) string {
	if filepath.Separator == '\\' && strings.HasPrefix(p, "/") {
		return "C:" + filepath.FromSlash(p)
	}
	return p
}

// claudeEdits is Claude's edit tools, for checkout root and working
// directory dir as the agent sees them (osPath).
func claudeEdits(root, dir string) *EditNaming {
	return &EditNaming{
		Tools: map[string][]string{
			"Write": {filePathField}, "Edit": {filePathField}, "MultiEdit": {filePathField},
			"NotebookEdit": {"notebook_path"},
		},
		Root: osPath(root), WorkDir: osPath(dir),
	}
}

// editsTranscript is the transcript at path with naming. On Windows, its
// absolute tool paths are put on drive C: (C:/work/repo/...), as osPath
// puts the roots.
func editsTranscript(t *testing.T, path string, naming *EditNaming) Transcript {
	t.Helper()
	if filepath.Separator == '\\' {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		path = writeTemp(t, []byte(strings.ReplaceAll(string(data), `path":"/`, `path":"C:/`)))
	}
	tr := fileTranscript(path)
	tr.Edits = naming
	return tr
}

// edited is every files.edited body of events, in order.
func edited(t *testing.T, events []livestream.Event) []string {
	t.Helper()
	var bodies []string
	for _, e := range events {
		if e.Kind == kindEdited {
			bodies = append(bodies, string(e.Body))
		}
	}
	return bodies
}

func TestFilesEditedFollowsItsLine(t *testing.T) {
	t.Parallel()
	events := drain(t, newTestSource(t, editsTranscript(t, editsFixture, claudeEdits("/work/repo", "/work/repo/sub"))))
	want := []string{
		`{"paths":[{"path":"src/a.go","at":"2026-10-21T09:00:01.000Z"}]}`,
		// The failed Edit of rel/b.go counts nothing; the next one does,
		// joined to the working directory.
		`{"paths":[{"path":"sub/rel/b.go","at":"2026-10-21T09:00:05.000Z"}]}`,
		// The MultiEdit outside the checkout and the Read count nothing.
		`{"paths":[{"path":"nb.ipynb","at":"2026-10-21T09:00:07.000Z"}]}`,
	}
	if got := edited(t, events); !slices.Equal(got, want) {
		t.Fatalf("files.edited bodies:\ngot  %q\nwant %q", got, want)
	}
	for i, e := range events {
		if e.Kind != kindEdited {
			continue
		}
		// Right after the records event of the line holding the result,
		// at that line's time.
		prev := events[i-1]
		if prev.Kind != kindRecords || !e.TS.Equal(prev.TS) {
			t.Fatalf("seq %d: files.edited after %s at %s, want right after its line's records, at %s", i+1, prev.Kind, prev.TS, e.TS)
		}
		if r := decodeRecords(t, prev); r[0].Op != transcript.OpResult {
			t.Fatalf("seq %d: files.edited follows %+v, want the result's line", i+1, r)
		}
	}
}

func TestEditsNilEmitsNoFilesEdited(t *testing.T) {
	t.Parallel()
	with := drain(t, newTestSource(t, editsTranscript(t, editsFixture, claudeEdits("/work/repo", "/work/repo/sub"))))
	without := drain(t, newTestSource(t, editsTranscript(t, editsFixture, nil)))
	var rest []livestream.Event
	for _, e := range with {
		if e.Kind != kindEdited {
			rest = append(rest, e)
		}
	}
	if len(rest) == len(with) {
		t.Fatal("the fixture has no files.edited events")
	}
	requireSameEvents(t, without, rest)
}

func TestFilesEditedResetToEverySeqEqualsStraightRead(t *testing.T) {
	t.Parallel()
	for _, path := range []string{editsFixture, subagentFixture} {
		tr := editsTranscript(t, path, claudeEdits("/work/repo", "/work/repo/sub"))
		tr.Subagents = testNaming(nil)
		s := newTestSource(t, tr)
		s.Ended()
		straight := drain(t, s)
		for n := int64(1); n <= int64(len(straight))+1; n++ {
			if err := s.ResetTo(n); err != nil {
				t.Fatalf("%s: ResetTo(%d): %v", path, n, err)
			}
			requireSameEvents(t, drain(t, s), straight[n-1:])
		}
		// A new source (a restart, an attach) produces the same events.
		again := newTestSource(t, tr)
		again.Ended()
		requireSameEvents(t, drain(t, again), straight)
	}
}

func TestFilesEditedTimeIsTheToolUsesNotTheReadTime(t *testing.T) {
	t.Parallel()
	// An attach of an old session reads it long after: the edit's time is
	// still its message's.
	s := newTestSource(t, editsTranscript(t, editsFixture, claudeEdits("/work/repo", "/work/repo/sub")))
	for _, b := range edited(t, drain(t, s)) {
		if strings.Contains(b, readTime.Format(editedLayout)) || !strings.Contains(b, `"at":"2026-10-21T09:00:0`) {
			t.Fatalf("body %s, want the tool_use message's time", b)
		}
	}
}

func TestEditPathsAgainstLinkedRootsAndDirs(t *testing.T) {
	t.Parallel()
	n := &EditNaming{
		Tools: map[string][]string{"Write": {filePathField}},
		Root:  osPath(linkedRoot), RootResolved: osPath("/private/tmp/repo"),
		WorkDir: osPath("/private/tmp/repo/sub"),
	}
	e := newEdits(n)
	for _, c := range []struct {
		in, want string
		ok       bool
	}{
		{"/tmp/repo/a.go", "a.go", true},
		{"/private/tmp/repo/b/c.go", "b/c.go", true},
		// Through the launch link outside the checkout: not sent, as a
		// resume (whose working folder is the transcript's cwd) couldn't place it.
		{"/home/me/link/sub/d.go", "", false},
		{"e.go", "sub/e.go", true},
		{"./x/../f.go", "sub/f.go", true},
		{"../g.go", "g.go", true},
		{"../../outside.go", "", false},
		{"/etc/passwd", "", false},
		{linkedRoot, "", false}, // the root itself is no file
		{"/tmp/repo/../other/h.go", "", false},
		{"", "", false},
		{"Src/Mixed.GO", "sub/Src/Mixed.GO", true}, // case kept as written
	} {
		got, ok := e.relPath(osPath(c.in))
		if got != c.want || ok != c.ok {
			t.Errorf("relPath(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
	// A working directory outside the checkout resolves no relative path.
	if _, ok := newEdits(&EditNaming{Tools: n.Tools, Root: osPath(linkedRoot), WorkDir: osPath("/elsewhere")}).relPath("a.go"); ok {
		t.Fatal("a relative path from outside the checkout was kept")
	}
}

// scripted is an adapter that returns lines[i] for transcript line i: the
// records an edge case needs, which a real Claude transcript rarely has.
type scripted struct {
	lines [][]transcript.Record
	n     int
}

func (a *scripted) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for range strings.Count(string(chunk), "\n") {
		if a.n < len(a.lines) {
			out = append(out, a.lines[a.n]...)
		}
		a.n++
	}
	return out
}

// scriptedTranscript streams lines through a scripted adapter, one
// transcript line ("{}") per entry.
func scriptedTranscript(t *testing.T, lines [][]transcript.Record) Transcript {
	t.Helper()
	path := writeTemp(t, []byte(strings.Repeat("{}\n", len(lines))))
	tr := fileTranscript(path)
	tr.NewAdapter = func() Adapter { return &scripted{lines: lines} }
	tr.Edits = claudeEdits("/r", "/r")
	return tr
}

func ts(s string) json.RawMessage { return json.RawMessage(`"2026-10-21T09:00:` + s + `.000Z"`) }

// toolUse is a tool_use block of tool name editing path (osPath).
func toolUse(id, name, path string) string {
	return fmt.Sprintf(`{"type":"tool_use","id":%q,"name":%q,"input":{"file_path":%q}}`, id, name, osPath(path))
}

func success() *transcript.ToolResult {
	return &transcript.ToolResult{Status: transcript.ToolStatusSuccess}
}

func TestFilesEditedEdgeCases(t *testing.T) {
	t.Parallel()
	content := func(blocks ...string) json.RawMessage { return json.RawMessage("[" + strings.Join(blocks, ",") + "]") }
	lines := [][]transcript.Record{
		// 1: two edits in one message; a result without a ToolUseID
		// targets the message's last tool_use block (b.go).
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, TS: ts("01"), Content: content(toolUse("t1", "Write", "/r/a.go"), toolUse("t2", "Edit", "/r/b.go"))}},
		{{Op: transcript.OpResult, ID: "m1", Result: success()}},
		// 3: the message restated (later time): counted once, at the
		// first time; t1's result then counts a.go.
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, TS: ts("05"), Content: content(toolUse("t1", "Write", "/r/a.go"), toolUse("t2", "Edit", "/r/b.go"))}},
		{{Op: transcript.OpResult, ID: "m1", ToolUseID: "t2", Result: success()}, {Op: transcript.OpResult, ID: "m1", ToolUseID: "t1", Result: success()}},
		// 5: an append carries a new edit with its own time; an error
		// result counts nothing, and a later success for it neither.
		{{Op: transcript.OpAppend, ID: "m1", TS: ts("06"), Content: content(toolUse("t3", "Write", "/r/c.go"))}},
		{{Op: transcript.OpResult, ID: "m1", ToolUseID: "t3", Result: &transcript.ToolResult{Status: transcript.ToolStatusError}}},
		{{Op: transcript.OpResult, ID: "m1", ToolUseID: "t3", Result: success()}},
		// 8: a result inlined in its block counts at once; a message
		// without a time notes nothing.
		{{Op: transcript.OpMessage, ID: "m2", Role: transcript.TypeAssistant, TS: ts("08"), Content: content(`{"type":"tool_use","id":"t4","name":"Write","input":{"file_path":` + strconv.Quote(osPath("/r/d.go")) + `},"result":{"status":"success","output":""}}`)}},
		{{Op: transcript.OpMessage, ID: "m3", Role: transcript.TypeAssistant, Content: content(toolUse("t5", "Write", "/r/e.go"))}},
		{{Op: transcript.OpResult, ID: "m3", ToolUseID: "t5", Result: success()}},
		// 11: two results for one path in a line: one entry, its latest time.
		{{Op: transcript.OpMessage, ID: "m4", Role: transcript.TypeAssistant, TS: ts("11"), Content: content(toolUse("t6", "Edit", "/r/f.go"))}, {Op: transcript.OpAppend, ID: "m4", TS: ts("12"), Content: content(toolUse("t7", "Edit", "/r/f.go"))}},
		{{Op: transcript.OpResult, ID: "m4", ToolUseID: "t6", Result: success()}, {Op: transcript.OpResult, ID: "m4", ToolUseID: "t7", Result: success()}},
	}
	got := edited(t, drain(t, newTestSource(t, scriptedTranscript(t, lines))))
	want := []string{
		`{"paths":[{"path":"b.go","at":"2026-10-21T09:00:01.000Z"}]}`,
		`{"paths":[{"path":"a.go","at":"2026-10-21T09:00:01.000Z"}]}`,
		`{"paths":[{"path":"d.go","at":"2026-10-21T09:00:08.000Z"}]}`,
		`{"paths":[{"path":"f.go","at":"2026-10-21T09:00:12.000Z"}]}`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("files.edited bodies:\ngot  %q\nwant %q", got, want)
	}
}

func TestFilesEditedOrderAndBatching(t *testing.T) {
	t.Parallel()
	var blocks []string
	var res []transcript.Record
	for i := range 250 {
		id := fmt.Sprintf("t%d", i)
		blocks = append(blocks, toolUse(id, "Write", fmt.Sprintf("/r/f%03d.go", i)))
		res = append(res, transcript.Record{Op: transcript.OpResult, ID: "m1", ToolUseID: id, Result: success()})
	}
	agent := `{"type":"tool_use","id":"ta","name":"Agent","input":{}}`
	res = append(res, transcript.Record{Op: transcript.OpResult, ID: "m1", ToolUseID: "ta", Result: &transcript.ToolResult{Status: transcript.ToolStatusSuccess, Agent: &transcript.ToolResultAgent{ID: "a1"}}})
	res = append(res, transcript.Record{Op: transcript.OpUsage, ID: "m1", Usage: &transcript.CallUsage{Model: "m-1"}})
	lines := [][]transcript.Record{
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, TS: ts("01"), Content: json.RawMessage("[" + strings.Join(append(blocks, agent), ",") + "]")}},
		res,
	}
	tr := scriptedTranscript(t, lines)
	tr.Subagents = testNaming(nil)
	events := drain(t, newTestSource(t, tr))
	want := []string{kindOpen, kindRecords, kindRecords, kindSpawned, kindConfig, kindEdited, kindEdited, kindEdited}
	if got := kinds(events); !slices.Equal(got, want) {
		t.Fatalf("kinds:\ngot  %v\nwant %v", got, want)
	}
	var total int
	for i, b := range edited(t, events) {
		var body editedBody
		if err := json.Unmarshal([]byte(b), &body); err != nil {
			t.Fatal(err)
		}
		if n := len(body.Paths); n != []int{100, 100, 50}[i] {
			t.Fatalf("event %d has %d paths", i, n)
		}
		if body.Paths[0].Path != fmt.Sprintf("f%03d.go", total) {
			t.Fatalf("event %d starts at %s, want record order", i, body.Paths[0].Path)
		}
		total += len(body.Paths)
	}
}

func TestEditCallsAreBounded(t *testing.T) {
	t.Parallel()
	// One call more than the bound: the oldest is forgotten, so its
	// success counts nothing, while the newest one's still counts.
	e := newEdits(claudeEdits("/r", "/r"))
	for i := range maxEditCalls + 1 {
		e.note(fmt.Sprintf("t%d", i), "Write", json.RawMessage(fmt.Sprintf(`{"file_path":%q}`, osPath(fmt.Sprintf("/r/f%d.go", i)))), ts("01"))
	}
	result := func(id string) []editedPath {
		return e.feed([]transcript.Record{{Op: transcript.OpResult, ID: "m1", ToolUseID: id, Result: success()}})
	}
	if got := result("t0"); len(got) != 0 {
		t.Fatalf("the forgotten call t0 counted %v", got)
	}
	if got := result("t1"); len(got) != 1 || got[0].Path != "f1.go" {
		t.Fatalf("the oldest remembered call t1 counted %v, want f1.go", got)
	}
	last := fmt.Sprintf("t%d", maxEditCalls)
	if got := result(last); len(got) != 1 || got[0].Path != fmt.Sprintf("f%d.go", maxEditCalls) {
		t.Fatalf("the newest call %s counted %v", last, got)
	}
}

// A session launched through a link inside the checkout (Expect: the
// folder as given) and the same session found by its transcript's cwd
// (Locate: as the agent resolved it) produce the same events.
func TestLaunchAndResumeSpellingsGiveTheSameEvents(t *testing.T) {
	t.Parallel()
	const root, sub = "/work/repo", "/work/repo/sub"
	launch := claudeEdits(root, root+"/lnk") // repo/lnk -> repo/sub
	launch.RootResolved, launch.WorkDir = osPath(root), osPath(sub)
	resume := claudeEdits(root, sub)
	resume.RootResolved, resume.WorkDir = osPath(root), osPath(sub)
	a := drain(t, newTestSource(t, editsTranscript(t, editsFixture, launch)))
	b := drain(t, newTestSource(t, editsTranscript(t, editsFixture, resume)))
	requireSameEvents(t, a, b)
	// The fixture's relative edit (rel/b.go) is under sub/, not lnk/.
	if got := edited(t, a); len(got) != 3 || !strings.Contains(got[1], `"sub/rel/b.go"`) {
		t.Fatalf("files.edited %q", got)
	}
}

// Paths entire-api would drop (its ValidPath) are never sent, and a line
// whose every edit is such a path sends no event.
func TestInvalidPathsAreNotSent(t *testing.T) {
	t.Parallel()
	for _, p := range []string{
		"a\x01b.go", "evil\u202egp.go", "zw\u200b.go", "bom\ufeff.go", "iso\u2066.go",
		"line\u2028.go", "bad\xff.go", strings.Repeat("x", maxPathBytes+1),
		// Format characters: zero-width, tag, soft hyphen; a variation
		// selector; space separators other than U+0020.
		"a\u200bb", "a\U000E0041b", "a\uFE0Fb", "a\u00ADb", "a\u00A0b", "a\u3000b",
		// Not clean: a segment that is empty, "." or "..", or starts or
		// ends with a space; an absolute path.
		"dir/ x", "x /y", " a", "a ", "a//b", "./a", "a/../b", "a/", "/a",
	} {
		if validPath(p) {
			t.Errorf("validPath(%q) = true", p)
		}
	}
	for _, p := range []string{"src/" + strings.Repeat("é", 510), "a b", "dir/a b/c.go", "caf\u00e9.go"} {
		if !validPath(p) {
			t.Errorf("validPath(%q) = false", p)
		}
	}
	input, err := json.Marshal(map[string]string{"file_path": osPath("/r/evil\u202egp.go")})
	if err != nil {
		t.Fatal(err)
	}
	lines := [][]transcript.Record{
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, TS: ts("01"),
			Content: json.RawMessage(`[{"type":"tool_use","id":"t1","name":"Write","input":` + string(input) + `}]`)}},
		{{Op: transcript.OpResult, ID: "m1", ToolUseID: "t1", Result: success()}},
	}
	if got := edited(t, drain(t, newTestSource(t, scriptedTranscript(t, lines)))); len(got) != 0 {
		t.Fatalf("sent %q", got)
	}
}

// A path is sent in NFC, so a decomposed spelling (as macOS file names
// often come) meets the composed one.
func TestEditPathsAreSentInNFC(t *testing.T) {
	t.Parallel()
	got, ok := newEdits(claudeEdits("/r", "/r")).editPath(osPath("/r/cafe\u0301/x.go"))
	if !ok || got != "caf\u00e9/x.go" {
		t.Fatalf("editPath = %q, %v; want the NFC form", got, ok)
	}
}

func TestEditedIsCalledPerFilesEditedProduced(t *testing.T) {
	t.Parallel()
	tr := editsTranscript(t, editsFixture, claudeEdits("/work/repo", "/work/repo/sub"))
	var calls []string
	// Through Options, as the Starter passes it.
	s, err := newSource(tr, Options{Edited: func(id string) { calls = append(calls, id) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	events := drain(t, s)
	if n := len(edited(t, events)); len(calls) != n || n == 0 || calls[0] != tr.SessionID {
		t.Fatalf("Edited called %v for %d files.edited events", calls, n)
	}
	// Skipping events (a resume) calls nothing.
	calls = nil
	if err := s.ResetTo(int64(len(events))); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 0 {
		t.Fatalf("ResetTo called Edited %v", calls)
	}
}

// A session launched through a link outside the checkout: Claude may spell
// its edits through the link at launch, but a resume or attach knows only
// the transcript's cwd. Both namings give the same events, so a ResetTo
// after a restart neither loses nor repeats one.
func TestOutsideLaunchLinkGivesTheSameEvents(t *testing.T) {
	t.Parallel()
	const root, sub, link = "/work/repo", "/work/repo/sub", "/home/me/link"
	// Both resolve the working folder to sub; the launch's own spelling
	// (link) is no input, as it would be the one difference.
	launch := &EditNaming{Tools: claudeEdits("", "").Tools, Root: osPath(root), RootResolved: osPath(root), WorkDir: osPath(sub)}
	resume := &EditNaming{Tools: launch.Tools, Root: osPath(root), RootResolved: osPath(root), WorkDir: osPath(sub)}
	content := func(id, path string) json.RawMessage {
		return json.RawMessage("[" + toolUse(id, "Write", path) + "]")
	}
	var lines [][]transcript.Record
	for i, path := range []string{link + "/a.go", "b.go", sub + "/c.go", root + "/d.go"} {
		id, msg := fmt.Sprintf("t%d", i), fmt.Sprintf("m%d", i)
		lines = append(lines,
			[]transcript.Record{{Op: transcript.OpMessage, ID: msg, Role: transcript.TypeAssistant, TS: ts("01"), Content: content(id, path)}},
			[]transcript.Record{{Op: transcript.OpResult, ID: msg, ToolUseID: id, Result: success()}})
	}
	run := func(n *EditNaming) []livestream.Event {
		tr := scriptedTranscript(t, lines)
		tr.Edits = n
		return drain(t, newTestSource(t, tr))
	}
	a, b := run(launch), run(resume)
	requireSameEvents(t, a, b)
	want := []string{
		`{"paths":[{"path":"sub/b.go","at":"2026-10-21T09:00:01.000Z"}]}`,
		`{"paths":[{"path":"sub/c.go","at":"2026-10-21T09:00:01.000Z"}]}`,
		`{"paths":[{"path":"d.go","at":"2026-10-21T09:00:01.000Z"}]}`,
	}
	if got := edited(t, a); !slices.Equal(got, want) {
		t.Fatalf("files.edited bodies:\ngot  %q\nwant %q", got, want)
	}
}

// For a transcript rewritten in place, Edited follows the files.edited
// events Next returns; the replay of what was already produced calls
// nothing.
func TestEditedIsNotCalledByARewriteReplay(t *testing.T) {
	t.Parallel()
	lines := [][]transcript.Record{
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, TS: ts("01"), Content: json.RawMessage("[" + toolUse("t1", "Write", "/r/a.go") + "]")}},
		{{Op: transcript.OpResult, ID: "m1", ToolUseID: "t1", Result: success()}},
		{{Op: transcript.OpMessage, ID: "m2", Role: transcript.TypeAssistant, TS: ts("02"), Content: json.RawMessage("[" + toolUse("t2", "Write", "/r/b.go") + "]")}},
		{{Op: transcript.OpResult, ID: "m2", ToolUseID: "t2", Result: success()}},
	}
	tr := scriptedTranscript(t, lines)
	path := writeTemp(t, []byte("{}\n{}\n"))
	adapters := 0
	tr.Open = func() (*os.File, error) { return os.Open(path) }
	tr.NewAdapter = func() Adapter { adapters++; return &scripted{lines: lines} }
	tr.RewritesInPlace = true
	calls := 0
	s, err := newSource(tr, Options{Edited: func(string) { calls++ }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	got := drain(t, s)
	if calls != 1 {
		t.Fatalf("Edited called %d times for the first edit", calls)
	}
	// The first line rewritten (longer, the same records) and two lines
	// appended: the four events already produced are replayed, then the
	// new ones returned.
	rewriteInPlace(t, path, "{ }\n{}\n{}\n{}\n")
	got = append(got, drain(t, s)...)
	if adapters < 2 {
		t.Fatal("the rewrite was not replayed")
	}
	if n := len(edited(t, got)); n != 2 || calls != n {
		t.Fatalf("Edited called %d times for %d files.edited events returned, want 2", calls, n)
	}
}

// Without a resolved working folder (the agent layer couldn't resolve it),
// a relative path is placed by nothing: the folder as given depends on how the
// session was found. An absolute path under the root still counts.
func TestUnresolvedDirPlacesNoRelativePath(t *testing.T) {
	t.Parallel()
	e := newEdits(&EditNaming{Tools: claudeEdits("", "").Tools, Root: osPath("/r"), RootResolved: osPath("/r")})
	if got, ok := e.relPath("a.go"); ok {
		t.Fatalf("relPath(a.go) = %q, want nothing without WorkDir", got)
	}
	if got, ok := e.relPath(osPath("/r/sub/a.go")); !ok || got != "sub/a.go" {
		t.Fatalf("relPath(/r/sub/a.go) = %q, %v", got, ok)
	}
}

// Rebase maps the root-relative path of each edit (an agent's nested
// checkouts) or drops it, after the path is placed and before it is
// checked; nil keeps it.
func TestRebaseMapsOrDropsEditPaths(t *testing.T) {
	t.Parallel()
	n := claudeEdits("/r", "/r/nested/w1")
	n.Rebase = func(rel string) (string, bool) {
		rest, ok := strings.CutPrefix(rel, "nested/w1/")
		switch {
		case ok:
			return rest, true
		case rel == "nested/w1":
			return "", false
		}
		return rel, true
	}
	e := newEdits(n)
	for _, c := range []struct {
		in, want string
		ok       bool
	}{
		{"/r/nested/w1/src/a.go", "src/a.go", true},
		{"c.go", "c.go", true}, // relative to the working folder, nested/w1
		{"/r/src/a.go", "src/a.go", true},
		{"/r/nested/w1", "", false},
		{"/r/nested/w1/cafe\u0301.go", "caf\u00e9.go", true},
	} {
		got, ok := e.editPath(osPath(c.in))
		if got != c.want || ok != c.ok {
			t.Errorf("editPath(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
	// A rebased path is still checked: one entire-api would drop is not sent.
	n.Rebase = func(string) (string, bool) { return "../x.go", true }
	if got, ok := newEdits(n).editPath(osPath("/r/a.go")); ok {
		t.Fatalf("an invalid rebased path %q was kept", got)
	}
}

// An edit tool in ToolPaths counts the paths its function reads from the
// input, under the same rules as Tools' fields: a path outside the root is
// dropped, a relative one is joined to the working folder, and only a
// successful result counts.
func TestToolPathsNameAnEditsPaths(t *testing.T) {
	t.Parallel()
	content := func(blocks ...string) json.RawMessage { return json.RawMessage("[" + strings.Join(blocks, ",") + "]") }
	change := func(id string, paths ...string) string {
		for i, p := range paths {
			if strings.HasPrefix(p, "/") {
				paths[i] = osPath(p)
			}
		}
		in, err := json.Marshal(map[string][]string{"paths": paths})
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf(`{"type":"tool_use","id":%q,"name":"Change","input":%s}`, id, in)
	}
	lines := [][]transcript.Record{
		{{Op: transcript.OpMessage, ID: "m1", Role: transcript.TypeAssistant, TS: ts("01"), Content: content(change("c1", "/r/a.go", "/elsewhere/x.go", "rel.go"))}},
		{{Op: transcript.OpResult, ID: "m1", ToolUseID: "c1", Result: success()}},
		{{Op: transcript.OpMessage, ID: "m2", Role: transcript.TypeAssistant, TS: ts("03"), Content: content(change("c2", "/r/failed.go"))}},
		{{Op: transcript.OpResult, ID: "m2", ToolUseID: "c2", Result: &transcript.ToolResult{Status: transcript.ToolStatusError}}},
	}
	tr := scriptedTranscript(t, lines)
	tr.Edits = &EditNaming{
		ToolPaths: map[string]func(json.RawMessage) []string{"Change": func(input json.RawMessage) []string {
			var in struct {
				Paths []string `json:"paths"`
			}
			if json.Unmarshal(input, &in) != nil {
				return nil
			}
			return in.Paths
		}},
		Root: osPath("/r"), WorkDir: osPath("/r/sub"),
	}
	got := edited(t, drain(t, newTestSource(t, tr)))
	want := []string{`{"paths":[{"path":"a.go","at":"2026-10-21T09:00:01.000Z"},{"path":"sub/rel.go","at":"2026-10-21T09:00:01.000Z"}]}`}
	if !slices.Equal(got, want) {
		t.Fatalf("files.edited bodies:\ngot  %q\nwant %q", got, want)
	}
}
