package codex

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The committed subagent fixture (internal/codex/testdata/subagent): the
// parent's and its subagent's thread IDs, its working folder, and the
// parent's session_meta as codex exec saves it.
const (
	fixtureDir        = "../../codex/testdata/subagent"
	fixtureParentID   = "01a262f1-e510-71a3-88da-303e44e511cc"
	fixtureChildID    = "01a262f1-e743-7680-a699-d45293b8f3e8"
	fixtureCWD        = `"/repo"`
	fixtureExecSource = `"originator":"codex_exec","cli_version":"0.176.0","source":"exec"`
	// fixtureSpawnLine is the parent's line (1-based) that names the
	// subagent as started: Codex saves the subagent's rollout after it.
	fixtureSpawnLine = 16
)

// fixtureAs reads the fixture's file name as session parent with subagent
// child, run in repo, saved by a terminal codex: the fixture's parent was
// saved by codex exec, whose sessions entire stream codex doesn't follow
// (it runs the TUI), so its session_meta's source is the TUI's here
// (source cli, originator codex-tui).
func fixtureAs(t *testing.T, dir, name, parent, child, repo string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	quoted, err := json.Marshal(repo)
	if err != nil {
		t.Fatal(err)
	}
	s := strings.NewReplacer(fixtureParentID, parent, fixtureChildID, child, fixtureCWD, string(quoted),
		fixtureExecSource, `"originator":"codex-tui","cli_version":"0.176.0","source":"cli"`).Replace(string(data))
	if name == "parent.jsonl" && !strings.Contains(s, `"source":"cli"`) {
		t.Fatal("the fixture's parent session_meta isn't codex exec's as expected")
	}
	return strings.SplitAfter(strings.TrimSuffix(s, "\n"), "\n")
}

// writeLines writes lines to a file of the test's, for the fake codex.
func writeLines(t *testing.T, path string, lines []string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(strings.Join(lines, "")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A session that spawns a subagent, end to end: the fake codex saves the
// fixture pair as Codex does (the parent's rollout, a line at a time, its
// subagent's rollout once the parent's spawn record is saved, then the rest
// of the parent's). Both sessions stream: the subagent's as
// <root>:agent:<thread>, opened with the root as its parent; the root's
// stream sends one subagent.spawned naming it; both close, and the run's
// log and closing line say so.
func TestCodexStreamsASubagent(t *testing.T) {
	fixtures, err := filepath.Abs(fixtureDir) // newCodexEnv leaves this folder
	if err != nil {
		t.Fatal(err)
	}
	e := newCodexEnv(t, `mkdir -p "$(dirname "$FILE")"
add "$HEAD"
CHILD="$(dirname "$FILE")/rollout-$(date +%Y-%m-%dT%H-%M-%S)-$CHILD_ID.jsonl"
while IFS= read -r line; do printf '%s\n' "$line" >> "$CHILD"; sleep 0.02; done < "$CHILD_LINES"
add "$TAIL"
sleep 0.3
exit 0
`)
	child := freshCodexID(2)
	childStream := e.id + ":agent:" + child
	parent := fixtureAs(t, fixtures, "parent.jsonl", e.id, child, e.repo)
	t.Setenv("HEAD", writeLines(t, filepath.Join(e.base, "head.jsonl"), parent[:fixtureSpawnLine]))
	t.Setenv("TAIL", writeLines(t, filepath.Join(e.base, "tail.jsonl"), parent[fixtureSpawnLine:]))
	t.Setenv("CHILD_LINES", writeLines(t, filepath.Join(e.base, "child.jsonl"), fixtureAs(t, fixtures, "child.jsonl", e.id, child, e.repo)))
	t.Setenv("CHILD_ID", child)
	if !strings.Contains(parent[fixtureSpawnLine-1], `"kind":"started","agent_thread_id":"`+child+`"`) {
		t.Fatalf("the parent's line %d isn't the spawn record: %s", fixtureSpawnLine, parent[fixtureSpawnLine-1])
	}
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())
	log := streamtest.StatusLogs(t, e.repo)

	kinds := e.in.Stored(childStream)
	if len(kinds) < 3 || kinds[0] != streamtest.KindOpen || kinds[len(kinds)-1] != streamtest.KindClose {
		t.Fatalf("subagent stored %v, want opened, its events and closed\n%s\n%s", kinds, term.String(), log)
	}
	var open struct {
		ParentSessionID string `json:"parentSessionId"`
	}
	if err := json.Unmarshal(e.in.Events(childStream)[0], &open); err != nil || open.ParentSessionID != e.id {
		t.Errorf("the subagent's session.open parent = %q, %v; want %s", open.ParentSessionID, err, e.id)
	}
	var childEvents []byte
	for _, ev := range e.in.Events(childStream) {
		childEvents = append(childEvents, ev...)
	}
	if !bytes.Contains(childEvents, []byte("child done")) {
		t.Errorf("the subagent's events lack its message:\n%s", childEvents)
	}
	rootEvents := e.in.Events(e.id)
	spawned := 0
	for i, kind := range e.in.Stored(e.id) {
		if kind == "subagent.spawned" {
			spawned++
			if !bytes.Contains(rootEvents[i], []byte(childStream)) {
				t.Errorf("the root's subagent.spawned names another: %s", rootEvents[i])
			}
		}
	}
	if spawned != 1 {
		t.Errorf("the root sent %d subagent.spawned, want 1: %v", spawned, e.in.Stored(e.id))
	}
	for _, ev := range rootEvents {
		if bytes.Contains(ev, []byte("child done")) {
			t.Errorf("the subagent's message was streamed as the root's: %s", ev)
		}
	}
	if ids := e.in.IDs(); len(ids) != 2 {
		t.Errorf("streamed sessions %q, want the root and its subagent", ids)
	}
	for _, want := range []string{"Streaming Codex session " + e.id, "Streaming Codex subagent " + child + " of " + e.id, "Codex session " + e.id + " ended"} {
		if !strings.Contains(log, want) {
			t.Errorf("the log lacks %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, agent.NotStreaming) || strings.Contains(term.String(), agent.NotStreaming) {
		t.Errorf("something wasn't streamed:\n%s\n%s", term.String(), log)
	}
	if !strings.Contains(term.String(), "(including 1 subagent's)") {
		t.Errorf("the closing line doesn't count the subagent:\n%s", term.String())
	}
}
