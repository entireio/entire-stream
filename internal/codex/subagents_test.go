package codex

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/trigger"
)

// The threads of the subagent fixture (testdata/subagent): the parent's
// and the subagent it spawned.
const (
	fixtureParent = "01a262f1-e510-71a3-88da-303e44e511cc"
	fixtureChild  = "01a262f1-e743-7680-a699-d45293b8f3e8"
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
	if !n.OnePerChild {
		t.Error("OnePerChild unset: a later call naming a child would move its card")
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

func TestSpawnOfTheFixture(t *testing.T) {
	t.Parallel()
	var got []string
	for _, l := range fixtureLines(t, "parent.jsonl") {
		if s, ok := spawnOf(l); ok {
			got = append(got, s.thread)
		}
	}
	if !slices.Equal(got, []string{fixtureChild}) {
		t.Errorf("the parent's spawned threads = %v, want [%s]", got, fixtureChild)
	}
	for i, l := range fixtureLines(t, "child.jsonl") {
		if s, ok := spawnOf(l); ok {
			t.Errorf("the child's line %d names %v", i+1, s)
		}
	}
	s, ok := spawnOf(fixtureSpawnLine(t))
	if want := time.Date(2026, 12, 11, 2, 32, 30, 300e6, time.UTC); !ok || !s.at.Equal(want) {
		t.Errorf("spawn = %+v, %v; want at %v", s, ok, want)
	}
}

func TestSpawnOfNamesNothingElse(t *testing.T) {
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
		{"a malformed thread ID", strings.Replace(line, fixtureChild, "../"+fixtureChild[3:], 1)},
		{"upper-case ID", strings.Replace(line, fixtureChild, strings.ToUpper(fixtureChild), 1)},
		{"no ID", strings.Replace(line, `"agent_thread_id":"`+fixtureChild+`",`, "", 1)},
		{"quoted in a message", `{"timestamp":"2026-12-10T23:10:12.426Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":` + string(quoted) + `}]}}`},
		{"quoted in an event", `{"type":"event_msg","payload":{"type":"agent_message","message":` + string(quoted) + `}}`},
		{"nested in another field", `{"type":"event_msg","payload":{"type":"other","inner":` + line + `}}`},
		{"truncated", line[:len(line)-1]},
	} {
		if s, ok := spawnOf([]byte(c.line)); ok {
			t.Errorf("%s: spawnOf = %v, want none", c.name, s)
		}
	}
	// Without a timestamp the thread is still named, at an unknown time.
	if s, ok := spawnOf([]byte(strings.Replace(line, `"timestamp":"2026-12-11T02:32:30.300Z",`, "", 1))); !ok || !s.at.IsZero() {
		t.Errorf("no timestamp: spawnOf = %+v, %v", s, ok)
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
	// Three more, one restating a thread: each line's, in order.
	f.appendText(spawnLineOf(t, threadB) + spawnLine + spawnLineOf(t, threadC))
	if got := f.scan(&s); !slices.Equal(got, []string{threadB, threadA, threadC}) {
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
	// Rewritten shorter: read from its start, every spawn named again
	// (the follower knows its children).
	f.write(spawnLineOf(t, threadA) + spawnLineOf(t, threadB))
	if got := f.scan(&s); !slices.Equal(got, []string{threadA, threadB}) {
		t.Fatalf("after the rewrite: %v, want [%s %s]", got, threadA, threadB)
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

// childRolloutName is the name Codex gives thread's first rollout file.
func childRolloutName(thread string) string {
	return "rollout-2026-12-10T23-10-12-" + thread + ".jsonl"
}

// subagentMeta is a session_meta line of subagent thread spawned by
// parent, as Codex 0.176 writes it.
func subagentMeta(thread, parent string) string {
	return `{"timestamp":"2026-12-10T23:10:12.473Z","type":"session_meta","payload":{"id":"` + thread +
		`","parent_thread_id":"` + parent + `","cwd":"/repo","originator":"codex_exec","source":{"subagent":{"thread_spawn":{"parent_thread_id":"` + parent +
		`","depth":1,"agent_path":"/root/x"}}},"thread_source":"subagent"}}` + "\n"
}

// childDay is thread's day folder, from its ID's time.
func childDay(t *testing.T, thread string, days int) string {
	t.Helper()
	at, ok := idTime(thread)
	if !ok {
		t.Fatalf("%s is no UUIDv7", thread)
	}
	return dayFolder(at.AddDate(0, 0, days))
}

func TestLocateChild(t *testing.T) {
	t.Parallel()
	child, err := os.ReadFile(filepath.Join("testdata", "subagent", "child.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, days := range []int{-1, 0, 1} { // the day before: a time zone apart
		cfg := rolloutConfig(t)
		path := writeRollout(t, cfg, childDay(t, fixtureChild, days), childRolloutName(fixtureChild), string(child))
		r, err := locateChild(cfg, fixtureChild, time.Time{}, fixtureParent)
		if err != nil {
			t.Fatalf("day %+d: %v", days, err)
		}
		if want := (Rollout{ID: fixtureChild, Path: path, CWD: "/repo"}); r != want {
			t.Errorf("day %+d: %+v, want %+v", days, r, want)
		}
	}
}

func TestLocateChildByTheSpawnTime(t *testing.T) {
	t.Parallel()
	const v4 = "3f0c1d2e-4b5a-4c6d-8e7f-0123456789ab" // no time in it
	spawned := time.Date(2030, 1, 2, 12, 0, 0, 0, time.UTC)
	for _, days := range []int{-1, 0, 1} {
		cfg := rolloutConfig(t)
		writeRollout(t, cfg, dayFolder(spawned.Local().AddDate(0, 0, days)), childRolloutName(v4), subagentMeta(v4, threadA))
		if _, err := locateChild(cfg, v4, spawned, threadA); err != nil {
			t.Errorf("day %+d of the spawn: %v", days, err)
		}
	}
	// With no time from either, there is nowhere to look.
	cfg := rolloutConfig(t)
	writeRollout(t, cfg, dayFolder(spawned.Local()), childRolloutName(v4), subagentMeta(v4, threadA))
	if _, err := locateChild(cfg, v4, time.Time{}, threadA); !errors.Is(err, errChildRefused) {
		t.Errorf("no time: %v, want refused", err)
	}
}

func TestLocateChildNotYet(t *testing.T) {
	t.Parallel()
	thread, parent := threadB, threadA
	for _, c := range []struct {
		name  string
		write func(cfg Config)
	}{
		{"no sessions folder", func(Config) {}},
		{"not written", func(cfg Config) {
			writeRollout(t, cfg, childDay(t, thread, 0), childRolloutName(threadC), subagentMeta(threadC, parent))
		}},
		{"empty", func(cfg Config) { writeRollout(t, cfg, childDay(t, thread, 0), childRolloutName(thread), "") }},
		{"session_meta half written", func(cfg Config) {
			meta := subagentMeta(thread, parent)
			writeRollout(t, cfg, childDay(t, thread, 0), childRolloutName(thread), meta[:len(meta)/2])
		}},
		{"two days on (not searched)", func(cfg Config) {
			writeRollout(t, cfg, childDay(t, thread, 2), childRolloutName(thread), subagentMeta(thread, parent))
		}},
		{"two days before (not searched)", func(cfg Config) {
			writeRollout(t, cfg, childDay(t, thread, -2), childRolloutName(thread), subagentMeta(thread, parent))
		}},
		{"only a continuation", func(cfg Config) {
			writeRollout(t, cfg, childDay(t, thread, 0), "rollout-2026-12-10T23-10-12-"+thread+"_"+threadD+".jsonl", subagentMeta(thread, parent))
		}},
		{"another session's continuation of its window", func(cfg Config) {
			writeRollout(t, cfg, childDay(t, thread, 0), "rollout-2026-12-10T23-10-12-"+threadD+"_"+thread+".jsonl", subagentMeta(thread, parent))
		}},
		{"compressed", func(cfg Config) {
			writeRollout(t, cfg, childDay(t, thread, 0), childRolloutName(thread)+".zst", subagentMeta(thread, parent))
		}},
	} {
		cfg := rolloutConfig(t)
		c.write(cfg)
		_, err := locateChild(cfg, thread, time.Time{}, parent)
		if !errors.Is(err, ErrUnknownSession) || errors.Is(err, errChildRefused) {
			t.Errorf("%s: %v, want not written yet", c.name, err)
		}
	}
}

// otherParent is what locateChild says of a subagent of another session.
const otherParent = "spawned by"

// noParent is what locateChild says of a subagent's rollout naming no
// parent, or two that differ.
const noParent = "names no parent"

func TestLocateChildRefuses(t *testing.T) {
	t.Parallel()
	thread, parent := threadB, threadA
	for _, c := range []struct {
		name, thread, meta, want string
		launcher                 string // parent when ""
	}{
		{"not a thread ID", "../" + thread[3:], "", "not a Codex session ID", ""},
		{"not a launcher ID", thread, subagentMeta(thread, "x"), "launcher", "x"},
		{"its own launcher", thread, subagentMeta(thread, thread), "launcher", thread},
		{"another session's ID", thread, subagentMeta(threadC, parent), "names session", ""},
		{"not a subagent", thread, metaLine("/repo", `"source":"exec"`), "not a subagent", ""},
		{"another parent", thread, subagentMeta(thread, threadC), otherParent, ""},
		{"a parent in neither field", thread, strings.ReplaceAll(subagentMeta(thread, parent), parent, ""), noParent, ""},
		{"the parent fields disagree", thread, strings.Replace(subagentMeta(thread, parent), `"parent_thread_id":"`+parent, `"parent_thread_id":"`+threadC, 1), noParent, ""},
		{"not a rollout", thread, `{"type":"event_msg","payload":{}}` + "\n", "not a Codex rollout", ""},
	} {
		cfg := rolloutConfig(t)
		if c.meta != "" {
			c.meta = strings.Replace(c.meta, `"id":"`+rolloutID+`"`, `"id":"`+thread+`"`, 1)
			writeRollout(t, cfg, childDay(t, thread, 0), childRolloutName(thread), c.meta)
		}
		if c.launcher == "" {
			c.launcher = parent
		}
		_, err := locateChild(cfg, c.thread, time.Time{}, c.launcher)
		if !errors.Is(err, errChildRefused) || errors.Is(err, ErrUnknownSession) || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want refused (%q)", c.name, err, c.want)
		}
		// Only a rollout naming another parent is waited for (as that
		// parent may verify later); one naming none is malformed.
		var other *otherParentError
		if errors.As(err, &other) != (c.want == otherParent) {
			t.Errorf("%s: %v: another parent's refusal %v, want %v", c.name, err, errors.As(err, &other), c.want == otherParent)
		}
	}
}

func TestLocateChildRefusesALinkedSessionsFolder(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	target := t.TempDir()
	if err := os.Symlink(target, filepath.Join(cfg.CodexHome, "sessions")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(target, filepath.FromSlash(childDay(t, threadB, 0)))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, childRolloutName(threadB)), []byte(subagentMeta(threadB, threadA)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := locateChild(cfg, threadB, time.Time{}, threadA); !errors.Is(err, errChildRefused) {
		t.Fatalf("err = %v, want the linked folder refused", err)
	}
}

// refused checks that err refuses the subagent, never to be looked for
// again.
func refused(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, errChildRefused) || errors.Is(err, ErrUnknownSession) {
		t.Errorf("%s: %v, want refused", what, err)
	}
}

func TestLocateChildRefusesANonRegularFile(t *testing.T) {
	t.Parallel()
	thread, parent := threadB, threadA
	// A link in the first day searched refuses, though the next day has
	// the real file: the search stops at the first match.
	cfg := rolloutConfig(t)
	target := filepath.Join(t.TempDir(), "rollout.jsonl")
	if err := os.WriteFile(target, []byte(subagentMeta(thread, parent)), 0o600); err != nil {
		t.Fatal(err)
	}
	writeRollout(t, cfg, childDay(t, thread, 1), childRolloutName(thread), subagentMeta(thread, parent))
	dir := filepath.Join(cfg.CodexHome, "sessions", filepath.FromSlash(childDay(t, thread, 0)))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, childRolloutName(thread))); err != nil {
		t.Fatal(err)
	}
	_, err := locateChild(cfg, thread, time.Time{}, parent)
	refused(t, "a link", err)
	// A folder by the rollout's name.
	cfg = rolloutConfig(t)
	if err := os.MkdirAll(filepath.Join(cfg.CodexHome, "sessions", filepath.FromSlash(childDay(t, thread, 0)), childRolloutName(thread)), 0o700); err != nil {
		t.Fatal(err)
	}
	_, err = locateChild(cfg, thread, time.Time{}, parent)
	refused(t, "a folder", err)
}

func TestLocateChildRefusesABusyDayFolder(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	busy := func(string) ([]fs.DirEntry, error) { return nil, errTooManyEntries }
	_, err := locateChildIn(cfg, threadB, time.Time{}, threadA, busy)
	refused(t, "a busy day folder", err)
}

func TestLocateChildRetriesAnUnreadableDayFolder(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, childDay(t, threadB, 0), childRolloutName(threadB), subagentMeta(threadB, threadA))
	dir := filepath.Dir(path)
	if err := os.Chmod(dir, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) }) //nolint:errcheck // readable again for TempDir's removal
	_, err := locateChild(cfg, threadB, time.Time{}, threadA)
	if !errors.Is(err, ErrUnknownSession) || errors.Is(err, errChildRefused) {
		t.Fatalf("an unreadable day folder: %v, want looked at again", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := locateChild(cfg, threadB, time.Time{}, threadA); err != nil {
		t.Fatalf("readable again: %v", err)
	}
}

// A subagent's rollout that can't be read for now (its mode: a system
// error, as too many open files would be) is looked at again, not refused
// for good; its listing message is Codex's too.
func TestLocateChildRetriesAnUnreadableRollout(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, childDay(t, threadB, 0), childRolloutName(threadB), subagentMeta(threadB, threadA))
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	_, err := locateChild(cfg, threadB, time.Time{}, threadA)
	if !errors.Is(err, ErrUnknownSession) || errors.Is(err, errChildRefused) {
		t.Fatalf("an unreadable rollout: %v, want looked at again", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := locateChild(cfg, threadB, time.Time{}, threadA); err != nil {
		t.Fatalf("readable again: %v", err)
	}
}

func TestListErrorNamesCodex(t *testing.T) {
	t.Parallel()
	for _, err := range []error{listError(threadB, errTooManyEntries), listError(threadB, &fs.PathError{Op: "open", Path: "x", Err: fs.ErrPermission})} {
		if !strings.HasPrefix(err.Error(), "codex: ") {
			t.Errorf("%q has no codex: prefix", err)
		}
	}
}

// A rollout rewritten (its first bytes changed), longer than what was
// read, is read again from its start: a spawn in it isn't missed.
func TestSpawnScanRewrittenLonger(t *testing.T) {
	t.Parallel()
	f := newScanFile(t)
	var s spawnScan
	f.write(spawnLineOf(t, threadA))
	if got := f.scan(&s); !slices.Equal(got, []string{threadA}) {
		t.Fatalf("first scan %v", got)
	}
	f.write(spawnLineOf(t, threadB) + strings.Repeat("x", 4096) + "\n")
	if got := f.scan(&s); !slices.Equal(got, []string{threadB}) {
		t.Fatalf("rewritten longer: %v, want [%s]", got, threadB)
	}
	f.appendText(spawnLineOf(t, threadC)) // read on from there, not again
	if got := f.scan(&s); !slices.Equal(got, []string{threadC}) {
		t.Fatalf("appended: %v, want [%s]", got, threadC)
	}
}

// A subagent's rollout rewritten from its start (its first bytes changed)
// is decided again from its start: one now taking the item path is
// stopped, though it was decided before.
func TestChildDecidedAgainWhenRewritten(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	day := childDay(t, thread, 0)
	start := `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"c1"}}` + "\n"
	user := `{"timestamp":"2026-12-10T23:10:13.100Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"work"}]}}` + "\n"
	done := `{"timestamp":"2026-12-10T23:10:14.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"c1"}}` + "\n"
	path := writeRollout(t, cfg, day, childRolloutName(thread), subagentMeta(thread, threadA)+start+user+done)
	f := &rolloutFollower{cfg: cfg, r: Rollout{ID: threadA}, reported: map[string]bool{}, threads: &childThreads{}}
	c := &child{thread: thread, day: day, name: childRolloutName(thread), decider: transcript.NewCodexItemRolloutDecider()}
	if f.itemPath(c, false) || !c.decided {
		t.Fatalf("a response_item rollout: item path, or undecided (%v)", c.decided)
	}
	item := `{"timestamp":"2026-12-10T23:10:13.200Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"c1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"work"}]}}}` + "\n"
	rewritten := strings.Replace(subagentMeta(thread, threadA), "2026-12-10T23:10:12.473Z", "2026-12-10T23:10:12.999Z", 1) + start + item
	if err := os.WriteFile(path, []byte(rewritten), 0o600); err != nil {
		t.Fatal(err)
	}
	if !f.itemPath(c, false) || !c.dropped {
		t.Fatal("rewritten to the item path: not stopped")
	}
}

// A subagent's file rewritten from its start, longer than before, is read
// for its turns again from its start: a turn that ran in the old content
// runs no more when the new content has none running.
func TestChildTurnsReadAgainWhenRewritten(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	day := childDay(t, thread, 0)
	start := `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"c1"}}` + "\n"
	path := writeRollout(t, cfg, day, childRolloutName(thread), subagentMeta(thread, threadA)+start)
	f := &rolloutFollower{cfg: cfg, r: Rollout{ID: threadA}, reported: map[string]bool{}, threads: &childThreads{}}
	c := &child{thread: thread, day: day, name: childRolloutName(thread), r: Rollout{ID: thread, Path: path}}
	f.childOrder = []*child{c}
	if running, _ := f.childTurns(); len(running) != 1 {
		t.Fatalf("a turn started: running %v", running)
	}
	user := `{"timestamp":"2026-12-10T23:10:13.100Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"` + strings.Repeat("x", 400) + `"}]}}` + "\n"
	rewritten := strings.Replace(subagentMeta(thread, threadA), "2026-12-10T23:10:12.473Z", "2026-12-10T23:10:12.999Z", 1) + user
	if err := os.WriteFile(path, []byte(rewritten), 0o600); err != nil {
		t.Fatal(err)
	}
	if running, _ := f.childTurns(); len(running) != 0 {
		t.Fatalf("rewritten longer, no turn started: running %v", running)
	}
}

// A file whose first bytes can't be read (an I/O error, not a shorter
// file) is taken as unchanged: looked at again next time.
func TestHeadPrintReadErrorIsNoChange(t *testing.T) {
	t.Parallel()
	dir, err := os.Open(t.TempDir()) // ReadAt fails: a folder
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	h := headPrint{b: []byte("abc")}
	if h.changed(dir) {
		t.Fatal("a read error taken as a rewrite")
	}
	short := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(short, []byte("ab"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(short)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if !h.changed(f) {
		t.Fatal("a file shorter than its first bytes noted: not a rewrite")
	}
}

// A dropped subagent is no longer followed: its file's change marks
// nothing of it, and is judged as any new rollout is.
func TestNoteDroppedSubagent(t *testing.T) {
	t.Parallel()
	thread := fresh(1)
	folder := &trigger.Folder{Home: t.TempDir(), Path: []string{"sessions", "2026", "12", "10"}}
	ev := trigger.Event{Folder: folder, Name: childRolloutName(thread)}
	for _, dropped := range []bool{false, true} {
		c := &child{thread: thread, dropped: dropped}
		f := &rolloutFollower{chain: &rolloutChain{}, launched: true, children: map[string]*child{thread: c}, pending: map[string]int{}}
		f.note(ev)
		if c.dirty == dropped || (len(f.pending) == 1) != dropped {
			t.Errorf("dropped %v: dirty %v, pending %v", dropped, c.dirty, f.pending)
		}
	}
}

// lookingFollower is a follower of a root (spawningRoot) that spawns
// subagents threads, each written, its looks at its subagents made by the
// test (followChildren), every subagent started; opened counts the
// opens of each subagent's file by name.
func lookingFollower(t *testing.T, threads ...string) (f *rolloutFollower, opened map[string]int) {
	t.Helper()
	cfg := rolloutConfig(t)
	opened = map[string]int{}
	cfg.limits.opened = func(name string) { opened[name]++ }
	cfg.limits = cfg.limits.withDefaults()
	for _, th := range threads {
		writeChild(t, cfg, th, childRollout(t, th, rolloutID))
	}
	s, _ := spawningRoot(t, cfg, threads...)
	w, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	f = &rolloutFollower{ctx: t.Context(), cfg: cfg, starter: &fakeStarter{}, s: s, w: w, folders: map[string]*trigger.Folder{},
		ignored: map[string]bool{}, pending: map[string]int{}, judged: map[string]bool{}, reported: map[string]bool{}, threads: &childThreads{}}
	if err := f.take(s.rollout); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.closeChain)
	f.streamed = true
	f.followChildren(true)
	for _, c := range f.childOrder {
		if c.sess == nil {
			t.Fatalf("subagent %s not started", c.thread)
		}
	}
	return f, opened
}

// A look at the subagents opens only the files of those whose file
// changed (or that aren't started or watched): a started one's unchanged
// file isn't read at every look.
func TestFollowChildrenOpensOnlyWhatChanged(t *testing.T) {
	t.Parallel()
	a, b := fresh(1), fresh(2)
	f, opened := lookingFollower(t, a, b)
	clear(opened)
	f.followChildren(false)
	if len(opened) != 0 {
		t.Fatalf("an unrelated look opened %v", opened)
	}
	f.children[a].dirty = true
	f.followChildren(false)
	if opened[childRolloutName(a)] == 0 || opened[childRolloutName(b)] != 0 {
		t.Fatalf("a look after A's change opened %v", opened)
	}
}
