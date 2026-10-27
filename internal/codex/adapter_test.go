package codex

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"
)

const (
	historyAt   = "2026-10-25T10:00:00.000Z"
	deltaAt     = "2026-10-25T10:00:01.000Z"
	typeCommand = "commandExecution"
	typeAgent   = "agentMessage"
	keyType     = "type"
	keyText     = "text"
	keyItem     = "item"
	keyTurnID   = "turnId"
	keyContent  = "content"
	keyModel    = "model"

	keyInputTokens     = "inputTokens"
	keyCachedTokens    = "cachedInputTokens"
	keyOutputTokens    = "outputTokens"
	keyReasoningTokens = "reasoningOutputTokens"
	keyTotalTokens     = "totalTokens"

	completedM2 = "item/completed m2"
	historyM1   = "history m1"
	historyU1   = "history u1"
)

// logLines encodes entries as log lines.
func logLines(t *testing.T, entries ...logEntry) []byte {
	t.Helper()
	var out []byte
	for _, e := range entries {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		out = append(append(out, b...), '\n')
	}
	return out
}

// itemLine is an item line for a notification with the given item.
func itemLine(t *testing.T, method string, item map[string]any, ms int64) logEntry {
	t.Helper()
	p := map[string]any{keyItem: item, fieldThreadID: threadA, keyTurnID: "t1"}
	if method == methodItemCompleted {
		p["completedAtMs"] = ms
	} else {
		p["startedAtMs"] = ms
	}
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return logEntry{Op: opItem, Method: method, Params: b}
}

func historyLine(t *testing.T, item map[string]any, turnStatus string) logEntry {
	t.Helper()
	b, err := json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	return logEntry{Op: opHistory, TurnID: "t1", TurnStatus: turnStatus, At: historyAt, Item: b}
}

func command(id, status, output string) map[string]any {
	m := map[string]any{keyType: typeCommand, "id": id, "command": "/bin/zsh -lc 'ls'", "cwd": "/w", "status": status}
	if output != "" || status != statusInProgress {
		m["aggregatedOutput"] = output
	}
	if status != statusInProgress {
		m["exitCode"] = 0
	}
	return m
}

func agent(id, text string) map[string]any {
	return map[string]any{keyType: typeAgent, "id": id, keyText: text}
}

// folded folds records and returns each message's line by ID.
func folded(t *testing.T, records []transcript.Record) map[string]map[string]any {
	t.Helper()
	f := transcript.NewFolder(transcript.Options{Agent: "codex"})
	if _, err := f.Apply(records); err != nil {
		t.Fatal(err)
	}
	return linesByID(t, f.Lines())
}

func linesByID(t *testing.T, lines []byte) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	noID := 0
	for line := range bytes.SplitSeq(bytes.TrimSuffix(lines, []byte("\n")), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil {
			t.Fatalf("line %s: %v", line, err)
		}
		id, ok := m["id"].(string)
		if !ok { // a usage-only line: keyed by its place among them
			id = fmt.Sprintf("(no id) #%d", noID)
			noID++
		}
		out[id] = m
	}
	return out
}

// toolUse is the single tool_use block of a folded line.
func toolUse(t *testing.T, line map[string]any) map[string]any {
	t.Helper()
	content, ok := line["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("content = %v", line["content"])
	}
	block, ok := content[0].(map[string]any)
	if !ok {
		t.Fatalf("block = %v", content[0])
	}
	return block
}

// resultOf is a tool_use block's result (nil without one).
func resultOf(t *testing.T, line map[string]any) map[string]any {
	t.Helper()
	if r, ok := toolUse(t, line)["result"].(map[string]any); ok {
		return r
	}
	return nil
}

// agentText is the folded text of an agent message line.
func agentText(t *testing.T, line map[string]any) string {
	t.Helper()
	if text, ok := toolUse(t, line)[keyText].(string); ok {
		return text
	}
	return ""
}

func TestAdapterCommandRunsThenCompletes(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	recs := a.Feed(logLines(t, itemLine(t, methodItemStarted, command("c1", statusInProgress, ""), 1000)))
	line := folded(t, recs)["c1"]
	if line == nil || resultOf(t, line) != nil {
		t.Fatalf("started command: %v", line)
	}
	if in, ok := toolUse(t, line)["input"].(map[string]any); !ok || in["command"] != "ls" {
		t.Fatalf("input = %v", toolUse(t, line)["input"])
	}
	all := slices.Clone(recs)
	for _, chunk := range []string{"a\n", "b\n"} {
		recs = a.Feed(logLines(t, logEntry{Op: opOutput, ItemID: "c1", At: deltaAt, Text: chunk}))
		if len(recs) == 0 {
			t.Fatal("no records for output")
		}
		all = append(all, recs...)
	}
	if r := resultOf(t, folded(t, all)["c1"]); r == nil || r["output"] != "a\nb\n" {
		t.Fatalf("running result = %v", r)
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, command("c1", statusCompleted, "final\n"), 2000)))...)
	if r := resultOf(t, folded(t, all)["c1"]); r == nil || r["output"] != "final\n" || r["status"] != "success" {
		t.Fatalf("completed result = %v", r)
	}
	// Entries after completion are ignored.
	late := a.Feed(logLines(t,
		logEntry{Op: opOutput, ItemID: "c1", Text: "late"},
		itemLine(t, methodItemStarted, command("c1", statusInProgress, ""), 3000),
		itemLine(t, methodItemCompleted, command("c1", statusCompleted, "again"), 3000),
	))
	if len(late) != 0 {
		t.Fatalf("records after completion: %v", late)
	}
	a.assertEmpty(t)
}

func TestAdapterAgentTextGrows(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	final := "Hello, world: here it is."
	var all []transcript.Record
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemStarted, agent("m1", ""), 1000)))...)
	var shown []string
	for _, d := range []string{"Hel", "lo, ", "world", ": here", " it is."} {
		recs := a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", At: deltaAt, Text: d}))
		all = append(all, recs...)
		shown = append(shown, agentText(t, folded(t, all)["m1"]))
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, agent("m1", final), 2000)))...)
	if got := agentText(t, folded(t, all)["m1"]); got != final {
		t.Fatalf("final text = %q", got)
	}
	for _, s := range shown {
		if !strings.HasPrefix(final, s) {
			t.Fatalf("shown %q is not a prefix of %q", s, final)
		}
	}
	if shown[len(shown)-1] != final {
		t.Fatalf("deltas shown %q", shown)
	}
	a.assertEmpty(t)
}

// A seeded (history) in-progress agent message shows its history text while
// deltas arrive (they overlap it by an unknown amount), then its final text.
func TestAdapterSeededAgentMessage(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	var all []transcript.Record
	all = append(all, a.Feed(logLines(t, historyLine(t, agent("m2", "Hello, wo"), statusInProgress)))...)
	if got := agentText(t, folded(t, all)["m2"]); got != "Hello, wo" {
		t.Fatalf("seeded text = %q", got)
	}
	for _, d := range []string{"world", "!"} {
		all = append(all, a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m2", Text: d}))...)
		if got := agentText(t, folded(t, all)["m2"]); got != "Hello, wo" {
			t.Fatalf("seeded text after a delta = %q", got)
		}
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, agent("m2", "Hello, world!"), 2000)))...)
	if got := agentText(t, folded(t, all)["m2"]); got != "Hello, world!" {
		t.Fatalf("final text = %q", got)
	}
	a.assertEmpty(t)
}

// A history line for a running command, then its live completion.
func TestAdapterHistoryThenLiveCompletion(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	all := a.Feed(logLines(t, historyLine(t, command("c1", statusInProgress, ""), statusInProgress)))
	line := folded(t, all)["c1"]
	if line == nil || resultOf(t, line) != nil {
		t.Fatalf("history running command: %v", line)
	}
	if line["ts"] != historyAt {
		t.Fatalf("history ts = %v", line["ts"])
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, command("c1", statusCompleted, "out\n"), 2000)))...)
	if r := resultOf(t, folded(t, all)["c1"]); r == nil || r["output"] != "out\n" || r["status"] != "success" {
		t.Fatalf("completed result = %v", r)
	}
	a.assertEmpty(t)
}

// An item still inProgress in a finished (interrupted) turn is shown failed,
// never running forever.
func TestAdapterHistoryInterruptedItemFails(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	all := a.Feed(logLines(t, historyLine(t, command("c2", statusInProgress, ""), "interrupted")))
	r := resultOf(t, folded(t, all)["c2"])
	if r == nil || r["status"] != "error" {
		t.Fatalf("interrupted command result = %v", r)
	}
	if late := a.Feed(logLines(t, itemLine(t, methodItemCompleted, command("c2", statusCompleted, "x"), 2000))); len(late) != 0 {
		t.Fatalf("records after completion: %v", late)
	}
	a.assertEmpty(t)
}

// Deltas for an item not yet started are kept until it starts.
func TestAdapterOrphanDeltas(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	if recs := a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", Text: "Hi"})); len(recs) != 0 {
		t.Fatalf("records for an unknown item: %v", recs)
	}
	all := a.Feed(logLines(t, itemLine(t, methodItemStarted, agent("m1", ""), 1000)))
	all = append(all, a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", Text: " there"}))...)
	if got := agentText(t, folded(t, all)["m1"]); got != "Hi there" {
		t.Fatalf("text = %q", got)
	}
	// Orphans are bounded in count and size.
	b := newAdapter()
	for i := range maxOrphans + 10 {
		b.Feed(logLines(t, logEntry{Op: opText, ItemID: fmt.Sprint("o", i), Text: strings.Repeat("x", maxOrphanText+5)}))
	}
	if len(b.orphans) != maxOrphans {
		t.Fatalf("%d orphans kept", len(b.orphans))
	}
	for id, o := range b.orphans {
		if o.text.Len() > maxOrphanText {
			t.Fatalf("orphan %s holds %d bytes", id, o.text.Len())
		}
	}
}

func TestAdapterOutputKeepsTail(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	a.Feed(logLines(t, itemLine(t, methodItemStarted, command("c1", statusInProgress, ""), 1000)))
	big := strings.Repeat("é", maxOutput) // 2 bytes a rune: twice the cap
	recs := a.Feed(logLines(t, logEntry{Op: opOutput, ItemID: "c1", Text: big + "end"}))
	r := resultOf(t, folded(t, append(a.Feed(nil), recs...))["c1"])
	out, ok := r["output"].(string)
	if !ok || len(out) > maxOutput || !strings.HasSuffix(out, "end") || !strings.HasPrefix(out, "é") {
		t.Fatalf("output tail: %d bytes, starts %q", len(out), out[:min(4, len(out))])
	}
}

func TestAdapterSkipsBadLinesAndModel(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	in := []byte("not json\n{\"op\":\"item\",\"method\":\"item/started\",\"params\":{}}\n")
	in = append(in, logLines(t, logEntry{Op: opModel, Model: testModel})...)
	if recs := a.Feed(in); len(recs) != 0 {
		t.Fatalf("records: %v", recs)
	}
}

func TestLineModel(t *testing.T) {
	t.Parallel()
	for line, want := range map[string]string{
		`{"op":"model","at":"2026-10-25T10:00:00.000Z","model":"gpt-test"}`: testModel,
		`{"op":"text","itemId":"m1","text":"model"}`:                        "",
		`{"op":"item","method":"item/started","params":{"model":"x"}}`:      "",
		`not json`: "",
	} {
		if got := lineModel([]byte(line)); got != want {
			t.Errorf("lineModel(%s) = %q, want %q", line, got, want)
		}
	}
}

// fixture reads a testdata file's non-empty lines.
func fixture(t *testing.T, name string) [][]byte {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines [][]byte
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 64<<20)
	for sc.Scan() {
		if len(sc.Bytes()) > 0 {
			lines = append(lines, slices.Clone(sc.Bytes()))
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return lines
}

// daemonLog is the daemon fixture's notifications as log lines, with
// hand-made deltas for every agent message (its final text in pieces).
func daemonLog(t *testing.T) []byte {
	t.Helper()
	usage, model := rolloutUsage(t)
	out := logLines(t, logEntry{Op: opModel, At: historyAt, Model: model})
	for _, line := range fixture(t, "daemon.jsonl") {
		var n struct {
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(line, &n); err != nil {
			t.Fatal(err)
		}
		if n.Method == methodItemCompleted {
			var p struct {
				Item struct {
					Type string `json:"type"`
					ID   string `json:"id"`
					Text string `json:"text"`
				} `json:"item"`
			}
			if err := json.Unmarshal(n.Params, &p); err != nil {
				t.Fatal(err)
			}
			if p.Item.Type == typeAgent {
				for piece := range slices.Chunk([]byte(p.Item.Text), 7) {
					out = append(out, logLines(t, logEntry{Op: opText, ItemID: p.Item.ID, Text: string(piece)})...)
				}
			}
		}
		out = append(out, logLines(t, logEntry{Op: opItem, Method: n.Method, Params: n.Params})...)
		out = append(out, usage[completedID(t, n.Method, n.Params)]...)
	}
	return out
}

// completedID is an item/completed notification's item ID ("" otherwise).
func completedID(t *testing.T, method string, params json.RawMessage) string {
	t.Helper()
	if method != methodItemCompleted {
		return ""
	}
	var p struct {
		Item struct {
			ID string `json:"id"`
		} `json:"item"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		t.Fatal(err)
	}
	return p.Item.ID
}

// rolloutUsage is the rollout fixture's token_count snapshots as usage log
// lines (the daemon's thread/tokenUsage/updated), each keyed by the item
// completed just before it, where the daemon sends it; and its model.
func rolloutUsage(t *testing.T) (map[string][]byte, string) {
	t.Helper()
	camel := func(b map[string]int64) json.RawMessage {
		out, err := json.Marshal(map[string]int64{
			keyInputTokens: b["input_tokens"], keyCachedTokens: b["cached_input_tokens"],
			keyOutputTokens: b["output_tokens"], keyReasoningTokens: b["reasoning_output_tokens"],
			keyTotalTokens: b["total_tokens"],
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	usage, model, last := map[string][]byte{}, "", ""
	for _, line := range fixture(t, "rollout.jsonl") {
		var l struct {
			Type    string `json:"type"`
			Payload struct {
				Type  string `json:"type"`
				Model string `json:"model"`
				Item  struct {
					ID string `json:"id"`
				} `json:"item"`
				Info *struct {
					Total map[string]int64 `json:"total_token_usage"`
					Last  map[string]int64 `json:"last_token_usage"`
				} `json:"info"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(line, &l); err != nil {
			t.Fatal(err)
		}
		switch {
		case l.Type == "turn_context" && model == "":
			model = l.Payload.Model
		case l.Payload.Type == "item_completed":
			last = l.Payload.Item.ID
		case l.Payload.Type == "token_count" && l.Payload.Info != nil:
			usage[last] = append(usage[last], logLines(t, logEntry{Op: opUsage, TurnID: "t", At: historyAt,
				Total: camel(l.Payload.Info.Total), Last: camel(l.Payload.Info.Last)})...)
		}
	}
	if len(usage) == 0 || model == "" {
		t.Fatal("no usage or model in the rollout fixture")
	}
	return usage, model
}

// Chunking and replay don't change the records.
func TestAdapterChunkingAndReplay(t *testing.T) {
	t.Parallel()
	// The fixture, then a seeded running command with output deltas (ignored)
	// completing, a running command with deltas completing, and history
	// items of a finished turn.
	log := append(daemonLog(t), logLines(t,
		historyLine(t, command("h1", statusInProgress, "seed\n"), statusInProgress),
		logEntry{Op: opOutput, ItemID: "h1", Text: "ignored\n"},
		itemLine(t, methodItemStarted, command("c1", statusInProgress, ""), 1000),
		logEntry{Op: opOutput, ItemID: "c1", Text: "a\n"},
		logEntry{Op: opOutput, ItemID: "c1", Text: "b\n"},
		itemLine(t, methodItemCompleted, command("c1", statusCompleted, "a\nb\n"), 2000),
		itemLine(t, methodItemCompleted, command("h1", statusCompleted, "seed\nmore\n"), 2000),
		historyLine(t, agent("m9", "done"), statusCompleted),
		historyLine(t, command("h2", statusInProgress, ""), "interrupted"),
	)...)
	want := newAdapter().Feed(log)
	if len(want) == 0 {
		t.Fatal("no records from the fixture")
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20 {
		a := newAdapter()
		var got []transcript.Record
		for rest := log; len(rest) > 0; {
			n := min(1+rng.IntN(200), len(rest))
			got = append(got, a.Feed(rest[:n])...)
			rest = rest[n:]
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatal("chunked feeding gave other records")
		}
		a.assertEmpty(t)
	}
}

// The promise: for every completed item, the stream's folded line equals
// the stored transcript's (transcript.Convert of the rollout) on its role,
// message content and tool results.
func TestAdapterMatchesStored(t *testing.T) {
	t.Parallel()
	assertMatchesStored(t, daemonLog(t))
}

// The promise through history lines: each completed item of the fixture as
// a thread/turns/list item of a completed turn.
func TestAdapterHistoryMatchesStored(t *testing.T) {
	t.Parallel()
	usage, model := rolloutUsage(t)
	log := logLines(t, logEntry{Op: opModel, At: historyAt, Model: model})
	for _, line := range fixture(t, "daemon.jsonl") {
		var n struct {
			Method string `json:"method"`
			Params struct {
				Item          json.RawMessage `json:"item"`
				TurnID        string          `json:"turnId"`
				CompletedAtMs int64           `json:"completedAtMs"`
			} `json:"params"`
		}
		if err := json.Unmarshal(line, &n); err != nil {
			t.Fatal(err)
		}
		if n.Method != methodItemCompleted {
			continue
		}
		log = append(log, logLines(t, logEntry{Op: opHistory, TurnID: n.Params.TurnID, TurnStatus: statusCompleted,
			At: formatTime(time.UnixMilli(n.Params.CompletedAtMs)), Item: n.Params.Item})...)
		var id struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(n.Params.Item, &id); err != nil {
			t.Fatal(err)
		}
		log = append(log, usage[id.ID]...)
	}
	assertMatchesStored(t, log)
}

// assertMatchesStored checks the promise on the records of log: every
// completed item of the daemon fixture folds as Convert stores it.
func assertMatchesStored(t *testing.T, log []byte) {
	t.Helper()
	live := folded(t, newAdapter().Feed(log))

	var rollout []byte
	for _, line := range fixture(t, "rollout.jsonl") {
		rollout = append(append(rollout, line...), '\n')
	}
	storedLines, err := transcript.Convert(rollout, transcript.Options{Agent: "codex", CLIVersion: "test"})
	if err != nil {
		t.Fatal(err)
	}
	stored := linesByID(t, storedLines)

	completed := map[string]string{} // ID → type, from the daemon's item/completed
	for _, line := range fixture(t, "daemon.jsonl") {
		var n struct {
			Method string `json:"method"`
			Params struct {
				Item struct {
					Type string `json:"type"`
					ID   string `json:"id"`
				} `json:"item"`
			} `json:"params"`
		}
		if err := json.Unmarshal(line, &n); err != nil {
			t.Fatal(err)
		}
		if n.Method == methodItemCompleted {
			completed[n.Params.Item.ID] = n.Params.Item.Type
		}
	}
	matched, invisible := map[string]int{}, map[string]int{}
	for id, typ := range completed {
		l, s := live[id], stored[id]
		switch {
		case l == nil && s == nil:
			invisible[typ]++
		case l == nil || s == nil:
			t.Errorf("item %s (%s): live line %v, stored line %v", id, typ, l != nil, s != nil)
		default:
			// The role, the content (with tool results), the call's usage
			// and its model: only ts, order and the Options fields are
			// accepted live/stored differences.
			for _, field := range promiseFields {
				if !reflect.DeepEqual(l[field], s[field]) {
					t.Errorf("item %s (%s): %s differs\n live:   %#v\n stored: %#v", id, typ, field, l[field], s[field])
				}
			}
			matched[typ]++
			if typ == typeCommand || typ == "mcpToolCall" {
				if r := resultOf(t, l); r == nil {
					t.Errorf("item %s (%s): no result to compare", id, typ)
				}
			}
		}
	}
	t.Logf("completed items: %d; matched stored by type: %v; invisible on both sides: %v", len(completed), matched, invisible)
	if n, m, i := len(completed), sum(matched), sum(invisible); n != 27 || m != 17 || i != 10 {
		t.Errorf("%d completed items, %d matched, %d invisible; want 27, 17 and 10", n, m, i)
	}
	for id, s := range stored {
		if _, ok := completed[id]; ok {
			continue
		}
		if l := live[id]; strings.HasPrefix(id, "(no id)") && l != nil {
			for _, field := range promiseFields {
				if !reflect.DeepEqual(l[field], s[field]) {
					t.Errorf("usage-only line %s: %s differs\n live:   %#v\n stored: %#v", id, field, l[field], s[field])
				}
			}
			continue
		}
		t.Logf("stored only (not in the daemon capture): %s", id)
	}
	for id := range live {
		if _, ok := stored[id]; !ok {
			t.Errorf("live only: %s", id)
		}
	}
	usageLines := 0
	for _, l := range live {
		if l["input_tokens"] != nil {
			usageLines++
		}
	}
	if usageLines == 0 {
		t.Error("no live line has usage")
	}
}

// promiseFields are what a completed item's live line and stored line must
// have equal.
var promiseFields = []string{
	"type", "content", "model", "input_tokens", "output_tokens", "cache_read_tokens",
	"cache_write_tokens", "reasoning_tokens",
}

// assertEmpty checks that no per-item state is left once every item
// completed.
func (a *adapter) assertEmpty(t *testing.T) {
	t.Helper()
	if len(a.items)+len(a.seeded)+len(a.text)+len(a.output)+len(a.orphans)+len(a.dropped) != 0 {
		t.Fatalf("state left: items %d, seeded %d, text %d, output %d, orphans %d, dropped %d",
			len(a.items), len(a.seeded), len(a.text), len(a.output), len(a.orphans), len(a.dropped))
	}
}

func sum(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

// A live item/started after the item was seeded from history is ignored.
func TestAdapterStartedAfterSeedIgnored(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	a.Feed(logLines(t, historyLine(t, command("c1", statusInProgress, "seed\n"), statusInProgress)))
	if recs := a.Feed(logLines(t, itemLine(t, methodItemStarted, command("c1", statusInProgress, ""), 1000))); len(recs) != 0 {
		t.Fatalf("records for a live start after a seed: %v", recs)
	}
}

// A seeded running command shows its own history output; output deltas
// are ignored until it completes.
func TestAdapterSeededCommandOutput(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	all := a.Feed(logLines(t, historyLine(t, command("c1", statusInProgress, "seed\n"), statusInProgress)))
	if r := resultOf(t, folded(t, all)["c1"]); r["output"] != "seed\n" {
		t.Fatalf("seeded output = %v, want its history output", r["output"])
	}
	if recs := a.Feed(logLines(t, logEntry{Op: opOutput, ItemID: "c1", Text: "more"})); len(recs) != 0 {
		t.Fatalf("records for a seeded command's delta: %v", recs)
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, command("c1", statusCompleted, "final"), 2000)))...)
	if r := resultOf(t, folded(t, all)["c1"]); r["output"] != "final" {
		t.Fatalf("completed output = %v", r["output"])
	}
	a.assertEmpty(t)
}

// An orphan cut at its size cap shows its kept text (a prefix) and ignores
// later deltas until completion.
func TestAdapterOrphanCutAtSize(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	first := strings.Repeat("a", maxOrphanText-1)
	a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", Text: first + "bc"}))
	all := a.Feed(logLines(t, itemLine(t, methodItemStarted, agent("m1", ""), 1000)))
	if got := agentText(t, folded(t, all)["m1"]); got != first+"b" {
		t.Fatalf("shown %d bytes", len(got))
	}
	if recs := a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", Text: "d"})); len(recs) != 0 {
		t.Fatalf("records for a delta after a cut: %v", recs)
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, agent("m1", first+"bcd"), 2000)))...)
	if got := agentText(t, folded(t, all)["m1"]); got != first+"bcd" {
		t.Fatalf("final text: %d bytes", len(got))
	}
	a.assertEmpty(t)
}

// An orphan dropped whole at the count cap ignores its deltas once started;
// the dropped IDs are bounded.
func TestAdapterOrphanDroppedAtCount(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	for i := range maxOrphans {
		a.Feed(logLines(t, logEntry{Op: opText, ItemID: fmt.Sprint("o", i), Text: "x"}))
	}
	a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", Text: "Hel"}))
	all := a.Feed(logLines(t, itemLine(t, methodItemStarted, agent("m1", ""), 1000)))
	if recs := a.Feed(logLines(t, logEntry{Op: opText, ItemID: "m1", Text: "lo"})); len(recs) != 0 {
		t.Fatalf("records for a dropped orphan's delta: %v", recs)
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, agent("m1", "Hello"), 2000)))...)
	if got := agentText(t, folded(t, all)["m1"]); got != "Hello" {
		t.Fatalf("final text = %q", got)
	}
	for i := range maxDropped + 10 {
		a.Feed(logLines(t, logEntry{Op: opText, ItemID: fmt.Sprint("d", i), Text: "x"}))
	}
	if len(a.dropped) != maxDropped || len(a.droppedQ) != maxDropped {
		t.Fatalf("dropped IDs kept: %d (queue %d)", len(a.dropped), len(a.droppedQ))
	}
}

func TestCutRunes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		s    string
		n    int
		want string
	}{
		{"héllo", 2, "h"}, // é is 2 bytes: not split
		{"héllo", 3, "hé"},
		{"日本", 5, "日"},
		{"日本", 0, ""},
		{"abc", 10, "abc"},
	} {
		if got := cutRunes(tc.s, tc.n); got != tc.want {
			t.Errorf("cutRunes(%q, %d) = %q, want %q", tc.s, tc.n, got, tc.want)
		}
	}
}

// A history line for a completed item is timed at its at.
func TestAdapterCompletedHistoryUsesAt(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	all := a.Feed(logLines(t, historyLine(t, command("c1", statusCompleted, "out"), statusCompleted)))
	if line := folded(t, all)["c1"]; line == nil || line["ts"] != historyAt {
		t.Fatalf("line = %v", line)
	}
	a.assertEmpty(t)
}

// Output for a command not started yet is dropped; once started, the
// command ignores output deltas until it completes.
func TestAdapterOutputBeforeStart(t *testing.T) {
	t.Parallel()
	a := newAdapter()
	if recs := a.Feed(logLines(t, logEntry{Op: opOutput, ItemID: "c1", Text: "early"})); len(recs) != 0 {
		t.Fatalf("records for an unknown command: %v", recs)
	}
	all := a.Feed(logLines(t, itemLine(t, methodItemStarted, command("c1", statusInProgress, ""), 1000)))
	if recs := a.Feed(logLines(t, logEntry{Op: opOutput, ItemID: "c1", Text: "late"})); len(recs) != 0 {
		t.Fatalf("records for a delta after lost output: %v", recs)
	}
	all = append(all, a.Feed(logLines(t, itemLine(t, methodItemCompleted, command("c1", statusCompleted, "early late"), 2000)))...)
	if r := resultOf(t, folded(t, all)["c1"]); r["output"] != "early late" {
		t.Fatalf("output = %v", r["output"])
	}
	a.assertEmpty(t)
}

// usageLine is a usage update with total and last (input, cached, output,
// reasoning).
func usageLine(t *testing.T, total, last [4]int64) logEntry {
	t.Helper()
	enc := func(c [4]int64) json.RawMessage {
		b, err := json.Marshal(map[string]int64{keyInputTokens: c[0], keyCachedTokens: c[1], keyOutputTokens: c[2],
			keyReasoningTokens: c[3], keyTotalTokens: c[0] + c[2]})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	return logEntry{Op: opUsage, TurnID: "t1", At: deltaAt, Total: enc(total), Last: enc(last)}
}

func reasoning(id string) map[string]any {
	return map[string]any{keyType: "reasoning", "id": id, "summary": []any{}, keyContent: []any{}}
}

// usageOf is a folded line's usage fields.
func usageOf(line map[string]any) string {
	if line == nil {
		return "<no line>"
	}
	return fmt.Sprint(line["model"], " in=", line["input_tokens"], " out=", line["output_tokens"],
		" cache=", line["cache_read_tokens"], " reasoning=", line["reasoning_tokens"], " id=", line["id"])
}

func TestAdapterUsage(t *testing.T) {
	t.Parallel()
	done := func(item map[string]any) logEntry { return itemLine(t, methodItemCompleted, item, 1000) }
	for name, tc := range map[string]struct {
		lines []logEntry
		want  map[string]string // line key → usageOf
	}{
		"on the call's last assistant line": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(userMsg("u1", "hi")), done(reasoning("r1")), done(agent("a1", "x")), done(command("c1", statusCompleted, "o")),
				usageLine(t, [4]int64{100, 40, 10, 3}, [4]int64{100, 40, 10, 3}),
			},
			want: map[string]string{
				"a1": "<nil> in=<nil> out=<nil> cache=<nil> reasoning=<nil> id=a1",
				"c1": "m1 in=60 out=10 cache=40 reasoning=3 id=c1",
			},
		},
		// A repeated total closes nothing: the next update's call still
		// includes the items before the repeat.
		"a repeated update": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(agent("a1", "x")),
				usageLine(t, [4]int64{100, 0, 10, 0}, [4]int64{100, 0, 10, 0}),
				done(agent("a2", "y")),
				usageLine(t, [4]int64{100, 0, 10, 0}, [4]int64{100, 0, 10, 0}),
				done(agent("a3", "z")),
				usageLine(t, [4]int64{150, 0, 15, 0}, [4]int64{50, 0, 5, 0}),
			},
			want: map[string]string{
				"a1": "m1 in=100 out=10 cache=<nil> reasoning=<nil> id=a1",
				"a2": "<nil> in=<nil> out=<nil> cache=<nil> reasoning=<nil> id=a2",
				"a3": "m1 in=50 out=5 cache=<nil> reasoning=<nil> id=a3",
			},
		},
		// Reasoning only: a usage-only line keyed by the call's last item,
		// without a printed id.
		"a reasoning-only call": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(reasoning("r1")), done(reasoning("r2")),
				usageLine(t, [4]int64{10, 0, 2, 2}, [4]int64{10, 0, 2, 2}),
			},
			want: map[string]string{"(no id) #0": "m1 in=10 out=2 cache=<nil> reasoning=2 id=<nil>"},
		},
		// A user item ends the open call: its usage-only line has no item
		// of its own (keyed by its log line).
		"a user item ending a call": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(agent("a1", "x")),
				done(userMsg("u2", "next")),
				usageLine(t, [4]int64{10, 0, 1, 0}, [4]int64{10, 0, 1, 0}),
			},
			want: map[string]string{
				"a1":         "<nil> in=<nil> out=<nil> cache=<nil> reasoning=<nil> id=a1",
				"(no id) #0": "m1 in=10 out=1 cache=<nil> reasoning=<nil> id=<nil>",
			},
		},
		// After a resume, the first update's total covers the whole session:
		// only its last is the call's usage.
		"the first update after a resume": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(agent("a1", "x")),
				usageLine(t, [4]int64{90000, 80000, 900, 0}, [4]int64{300, 100, 20, 0}),
			},
			want: map[string]string{"a1": "m1 in=200 out=20 cache=100 reasoning=<nil> id=a1"},
		},
		"a model change between calls": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(agent("a1", "x")),
				usageLine(t, [4]int64{10, 0, 1, 0}, [4]int64{10, 0, 1, 0}),
				{Op: opModel, Model: "m2"},
				done(agent("a2", "y")),
				usageLine(t, [4]int64{30, 0, 3, 0}, [4]int64{20, 0, 2, 0}),
			},
			want: map[string]string{
				"a1": "m1 in=10 out=1 cache=<nil> reasoning=<nil> id=a1",
				"a2": "m2 in=20 out=2 cache=<nil> reasoning=<nil> id=a2",
			},
		},
		// A counter going down stops usage, as stored: later calls close
		// without any.
		"a decrease": {
			lines: []logEntry{
				{Op: opModel, Model: "m1"},
				done(agent("a1", "x")),
				usageLine(t, [4]int64{100, 0, 10, 0}, [4]int64{100, 0, 10, 0}),
				done(agent("a2", "y")),
				usageLine(t, [4]int64{50, 0, 5, 0}, [4]int64{50, 0, 5, 0}),
				done(agent("a3", "z")),
				usageLine(t, [4]int64{200, 0, 20, 0}, [4]int64{150, 0, 15, 0}),
			},
			want: map[string]string{
				"a1": "m1 in=100 out=10 cache=<nil> reasoning=<nil> id=a1",
				"a2": "<nil> in=<nil> out=<nil> cache=<nil> reasoning=<nil> id=a2",
				"a3": "<nil> in=<nil> out=<nil> cache=<nil> reasoning=<nil> id=a3",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			lines := folded(t, newAdapter().Feed(logLines(t, tc.lines...)))
			for key, want := range tc.want {
				if got := usageOf(lines[key]); got != want {
					t.Errorf("%s: %s, want %s", key, got, want)
				}
			}
		})
	}
}
