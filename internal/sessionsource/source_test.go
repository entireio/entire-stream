package sessionsource

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// fixtures are real Claude Code transcripts (from the CLI's transcript
// testdata).
var fixtures = []string{"testdata/claude_full.jsonl", "testdata/claude_full2.jsonl"}

// allFixtures are the transcript fixtures in testdata.
var allFixtures = append(slices.Clone(fixtures), "testdata/claude_subagents.jsonl")

var foldOpts = transcript.Options{Agent: "claude-code", CLIVersion: "0.5.1"}

// readTime stands in for the read time, so whole events compare equal.
var readTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func fileTranscript(path string) Transcript {
	return Transcript{
		SessionID:  "8b89dece-0f9b-4965-8436-fcec80f5ea06",
		Agent:      "Claude Code",
		CWD:        "/work/repo",
		NewAdapter: func() Adapter { return transcript.NewClaudeAdapter() },
		Open:       func() (*os.File, error) { return openShared(path) },
	}
}

// newTestSource is newSource for tests: its read time is readTime, and it
// starts knowing the clean lines (see redact) that the test sources before
// it found, and those of every fixture, as a source that has read them once
// does. A test that reads the same lines with many sources then redacts
// each line for real once, not once per source: under the race detector
// redacting claude_full2.jsonl takes about 5 s. Lines with secrets are
// never clean, so they are always redacted for real.
func newTestSource(t *testing.T, tr Transcript) *source {
	t.Helper()
	s := newUncachedSource(t, tr)
	seenClean.Lock()
	maps.Copy(s.clean, knownClean())
	maps.Copy(s.clean, seenClean.set)
	seenClean.Unlock()
	t.Cleanup(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		seenClean.Lock()
		defer seenClean.Unlock()
		maps.Copy(seenClean.set, s.clean)
	})
	return s
}

// newUncachedSource is newTestSource knowing no clean lines: every line it
// reads is redacted for real.
func newUncachedSource(t *testing.T, tr Transcript) *source {
	t.Helper()
	s, err := newSource(tr, Options{CLIVersion: "0.1.0", StreamVersion: "1.2.0"})
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return readTime }
	t.Cleanup(s.close)
	return s
}

// seenClean is the clean lines the test sources found, shared with the
// sources created after them.
var seenClean = struct {
	sync.Mutex

	set map[[sha256.Size]byte]struct{}
}{set: map[[sha256.Size]byte]struct{}{}}

// knownClean is the digests of the fixtures' lines that redact.JSONLBytes
// leaves unchanged, computed once with the real redaction, so that tests
// starting side by side don't each redact the same fixture.
var knownClean = sync.OnceValue(func() map[[sha256.Size]byte]struct{} {
	clean := map[[sha256.Size]byte]struct{}{}
	for _, path := range allFixtures {
		data, err := os.ReadFile(path)
		if err != nil {
			panic(err)
		}
		for line := range bytes.Lines(data) {
			r, err := redact.JSONLBytes(line)
			if err != nil {
				panic(err)
			}
			if bytes.Equal(r.Bytes(), line) {
				clean[sha256.Sum256(line)] = struct{}{}
			}
		}
	}
	return clean
})

// drain returns every event the source has now.
func drain(t *testing.T, s *source) []livestream.Event {
	t.Helper()
	var events []livestream.Event
	for {
		e, ok, err := s.Next()
		if err != nil {
			t.Fatalf("Next after %d events: %v", len(events), err)
		}
		if !ok {
			return events
		}
		events = append(events, e)
	}
}

func readFixture(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// writeTemp writes data to a fresh transcript file and returns its path.
func writeTemp(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "session.jsonl")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func appendFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := appendBytes(path, data); err != nil {
		t.Fatal(err)
	}
}

func appendBytes(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}

func decodeRecords(t *testing.T, e livestream.Event) []transcript.Record {
	t.Helper()
	if e.Kind != kindRecords {
		t.Fatalf("event kind %q, want %q", e.Kind, kindRecords)
	}
	var body struct {
		Records []transcript.Record `json:"records"`
	}
	if err := json.Unmarshal(e.Body, &body); err != nil {
		t.Fatalf("decode records body: %v", err)
	}
	if len(body.Records) == 0 {
		t.Fatal("records event without records")
	}
	return body.Records
}

func requireSameEvents(t *testing.T, got, want []livestream.Event) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Kind != want[i].Kind || !got[i].TS.Equal(want[i].TS) || !bytes.Equal(got[i].Body, want[i].Body) {
			t.Fatalf("event %d (seq %d) differs:\ngot  %s %s %s\nwant %s %s %s", i, i+1,
				got[i].Kind, got[i].TS, got[i].Body, want[i].Kind, want[i].TS, want[i].Body)
		}
	}
}

// Read uncached, so every fixture line is redacted for real.
func TestFoldEqualsConvert(t *testing.T) {
	t.Parallel()
	for _, path := range allFixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()
			data := readFixture(t, path)
			want, err := transcript.Convert(data, foldOpts)
			if err != nil {
				t.Fatal(err)
			}
			events := drain(t, newUncachedSource(t, fileTranscript(path)))
			if len(events) < 2 || events[0].Kind != kindOpen {
				t.Fatalf("want session.open and records, got %d events", len(events))
			}
			f := transcript.NewFolder(foldOpts)
			for _, e := range recordsEvents(events) {
				if _, err := f.Apply(decodeRecords(t, e)); err != nil {
					t.Fatal(err)
				}
			}
			if got := f.Lines(); !bytes.Equal(got, want) {
				t.Fatalf("folded records differ from Convert:\ngot  %d bytes\nwant %d bytes", len(got), len(want))
			}
		})
	}
}

func TestResetToEverySeqEqualsStraightRead(t *testing.T) {
	t.Parallel()
	for _, path := range fixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()
			s := newTestSource(t, fileTranscript(path))
			s.Ended()
			straight := drain(t, s)
			if last := straight[len(straight)-1]; last.Kind != kindClose {
				t.Fatalf("last event %q, want %q", last.Kind, kindClose)
			}
			// The same source, as the client resets it after a lower ack.
			for n := int64(1); n <= int64(len(straight))+1; n++ {
				if err := s.ResetTo(n); err != nil {
					t.Fatalf("ResetTo(%d): %v", n, err)
				}
				requireSameEvents(t, drain(t, s), straight[n-1:])
			}
			if err := s.ResetTo(int64(len(straight)) + 2); !shrunk(err) {
				t.Fatalf("ResetTo past the end: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", err)
			}
		})
	}
}

// recordsEvents returns the records events of events.
func recordsEvents(events []livestream.Event) []livestream.Event {
	var out []livestream.Event
	for _, e := range events {
		if e.Kind == kindRecords {
			out = append(out, e)
		}
	}
	return out
}

// producingLines returns, for each line count k, how many records events the
// first k complete lines of data give.
func producingLines(data []byte) []int {
	a := transcript.NewClaudeAdapter()
	counts := []int{0}
	for line := range bytes.Lines(data) {
		n := counts[len(counts)-1]
		if len(a.Feed(line)) > 0 {
			n++
		}
		counts = append(counts, n)
	}
	return counts
}

func TestRandomChunksEqualWholeRead(t *testing.T) {
	for _, path := range fixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data := readFixture(t, path)
			whole := drain(t, newTestSource(t, fileTranscript(path)))
			counts := producingLines(data)

			for seed := range uint64(3) {
				live := writeTemp(t, nil)
				s := newTestSource(t, fileTranscript(live))
				rng := rand.New(rand.NewPCG(seed, 1))
				var got []livestream.Event
				for written := 0; written < len(data); {
					n := min(len(data)-written, 1+rng.IntN(8<<10))
					appendFile(t, live, data[written:written+n])
					written += n
					s.Changed()
					got = append(got, drain(t, s)...)
					complete := bytes.Count(data[:written], []byte("\n"))
					if n, want := len(recordsEvents(got)), counts[complete]; n != want {
						t.Fatalf("seed %d, %d bytes written: %d records events, want %d (complete lines only)", seed, written, n, want)
					}
				}
				requireSameEvents(t, got, whole)
			}
		})
	}
}

func TestPartialLastLineIsNeverEmitted(t *testing.T) {
	data := readFixture(t, fixtures[0])
	whole := drain(t, newTestSource(t, fileTranscript(fixtures[0])))

	path := writeTemp(t, data[:len(data)-1]) // the last line lacks its newline
	s := newTestSource(t, fileTranscript(path))
	requireSameEvents(t, drain(t, s), whole[:len(whole)-1])

	// Ending the session does not emit it either: session.close follows.
	s.Ended()
	rest := drain(t, s)
	if len(rest) != 1 || rest[0].Kind != kindClose {
		t.Fatalf("after Ended: %d events, want only session.close", len(rest))
	}
	appendFile(t, path, []byte("\n"))
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("event after session.close: %v %v %v", e.Kind, ok, err)
	}
}

func TestLinesWithoutRecordsTakeNoSeq(t *testing.T) {
	data := readFixture(t, fixtures[0])
	whole := drain(t, newTestSource(t, fileTranscript(fixtures[0])))

	silent := "\n" +
		`{"type":"summary","summary":"Revert commit message","leafUuid":"x"}` + "\n" +
		`{"type":"file-history-snapshot","messageId":"m","snapshot":{}}` + "\n" +
		"   \n"
	path := writeTemp(t, append(bytes.Clone(data), silent...))
	s := newTestSource(t, fileTranscript(path))
	requireSameEvents(t, drain(t, s), whole)

	// The next producing line takes the next seq.
	appendFile(t, path, []byte(`{"type":"assistant","timestamp":"2026-03-18T01:00:00.000Z","message":{"id":"msg_after","role":"assistant","content":[{"type":"text","text":"after"}]}}`+"\n"))
	more := drain(t, s)
	if len(more) != 1 {
		t.Fatalf("got %d events after a producing line, want 1", len(more))
	}
	if r := decodeRecords(t, more[0]); r[0].SourceID != "msg_after" {
		t.Fatalf("unexpected record %+v", r[0])
	}
	if want := time.Date(2026, 3, 18, 1, 0, 0, 0, time.UTC); !more[0].TS.Equal(want) {
		t.Fatalf("event ts %s, want the line's %s", more[0].TS, want)
	}
}

// Each records event tells the transcript bytes its line ends at (its
// start when another event of the line, a config, follows it), and
// Position the bytes up to the last whole line read: lines that produce no
// event count, a line not yet whole doesn't.
func TestEventsTellTheirTranscriptPosition(t *testing.T) {
	data := readFixture(t, fixtures[0])
	var starts, ends []int64 // each line that produces a records event
	a := transcript.NewClaudeAdapter()
	end := int64(0)
	for line := range bytes.Lines(data) {
		start := end
		end += int64(len(line))
		if len(a.Feed(line)) > 0 {
			starts, ends = append(starts, start), append(ends, end)
		}
	}
	silent := `{"type":"summary","summary":"s","leafUuid":"x"}` + "\n"
	partial := `{"type":"assistant","timestamp":"2026-03-18T01:00:00.000Z"`
	path := writeTemp(t, append(bytes.Clone(data), silent+partial...))
	s := newTestSource(t, fileTranscript(path))
	events := drain(t, s)
	i := 0
	for n, e := range events {
		if e.Kind != kindRecords {
			continue
		}
		if i >= len(ends) {
			t.Fatalf("more than %d records events", len(ends))
		}
		want := ends[i]
		if n+1 < len(events) && events[n+1].Kind == kindConfig {
			want = starts[i]
			if events[n+1].Pos != ends[i] {
				t.Fatalf("config after records event %d: Pos %d, want %d (the end of its line)", i, events[n+1].Pos, ends[i])
			}
		}
		if e.Pos != want {
			t.Fatalf("records event %d: Pos %d, want %d", i, e.Pos, want)
		}
		i++
	}
	if i != len(ends) {
		t.Fatalf("%d records events, want %d", i, len(ends))
	}
	if p, whole := s.Position(), int64(len(data)+len(silent)); p != whole {
		t.Errorf("Position %d after the last event, want %d: the silent line in, the partial one out", p, whole)
	}
}

// A line that produces more than one event (records, then the subagent it
// launched) is covered only by its last: the ones before it, and Position
// while it is pending, tell the line's start, so an ack that stops inside
// the line doesn't count it as sent.
func TestOnlyALinesLastEventCoversIt(t *testing.T) {
	s := newTestSource(t, subagentTranscript(subagentFixture, testNaming(nil)))
	var prev livestream.Event
	var prevPosition int64
	spawns := 0
	for {
		e, ok, err := s.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if e.Kind == kindSpawned {
			spawns++
			if prev.Kind != kindRecords || prev.Pos >= e.Pos {
				t.Fatalf("spawn at Pos %d after %s at Pos %d, want its line's records event before it at the line's start", e.Pos, prev.Kind, prev.Pos)
			}
			if prevPosition != prev.Pos {
				t.Errorf("Position %d with the spawn pending, want the line's start %d", prevPosition, prev.Pos)
			}
			if p := s.Position(); p != e.Pos {
				t.Errorf("Position %d after the spawn, want its line's end %d", p, e.Pos)
			}
		}
		prev, prevPosition = e, s.Position()
	}
	if spawns == 0 {
		t.Fatal("no subagent.spawned event")
	}
}

func TestSessionOpenIsFirstAndStable(t *testing.T) {
	tr := fileTranscript(fixtures[0])
	first := drain(t, newTestSource(t, tr))[0]
	again := drain(t, newTestSource(t, tr))[0]
	const want = `{"agent":"Claude Code","cliVersion":"0.1.0","streamVersion":"1.2.0","cwd":"/work/repo"}`
	for _, e := range []livestream.Event{first, again} {
		if e.Kind != kindOpen || string(e.Body) != want {
			t.Fatalf("seq 1 is %s %s, want %s %s", e.Kind, e.Body, kindOpen, want)
		}
	}

	tr.SessionID += ":agent:a1"
	tr.ParentSessionID = "8b89dece-0f9b-4965-8436-fcec80f5ea06"
	sub := drain(t, newTestSource(t, tr))[0]
	const wantSub = `{"agent":"Claude Code","cliVersion":"0.1.0","streamVersion":"1.2.0","cwd":"/work/repo","parentSessionId":"8b89dece-0f9b-4965-8436-fcec80f5ea06"}`
	if string(sub.Body) != wantSub {
		t.Fatalf("subagent session.open %s, want %s", sub.Body, wantSub)
	}
}

// contentKey and typeKey are Claude transcript fields.
const contentKey, typeKey = "content", "type"

// oversized is a transcript whose content trips every cap.
func oversized(t *testing.T) []byte {
	t.Helper()
	// A multi-byte rune straddles the cut, which must stay on a rune boundary.
	long := strings.Repeat("a", maxString-1) + "é" + strings.Repeat("b", 50<<10)
	quarter := strings.Repeat("q", 250<<10)
	var b strings.Builder
	line := func(v any) {
		enc, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(enc)
		b.WriteByte('\n')
	}
	assistant := func(id, ts string, content ...any) {
		line(map[string]any{typeKey: "assistant", "timestamp": ts, "message": map[string]any{"id": id, "role": "assistant", contentKey: content}})
	}
	toolResults := func(ts string, results ...any) {
		line(map[string]any{typeKey: "user", "timestamp": ts, "message": map[string]any{"role": "user", contentKey: results}})
	}
	toolResult := func(id, out string) any {
		return map[string]any{typeKey: "tool_result", "tool_use_id": id, contentKey: out}
	}
	text := func(s string) any { return map[string]any{typeKey: "text", "text": s} }
	toolUse := func(id string, input any) any {
		return map[string]any{typeKey: "tool_use", "id": id, "name": "Bash", "input": input}
	}

	// Line 1: long text and a long tool input string, cut.
	assistant("msg_1", "2026-03-18T00:00:01.000Z", text(long), toolUse("toolu_big", map[string]any{"command": long, "n": 1}))
	// Line 2: a long tool output, cut.
	toolResults("2026-03-18T00:00:02.000Z", toolResult("toolu_big", long+long))
	// Line 3: five blocks under the string cap, over the record cap together.
	assistant("msg_2", "2026-03-18T00:00:03.000Z", text(quarter), text(quarter), text(quarter), text(quarter), text(quarter))
	// Lines 4 and 5: ten tool outputs under every record cap, over the event cap together.
	var uses, results []any
	for i := range 10 {
		id := fmt.Sprintf("toolu_%d", i)
		uses = append(uses, toolUse(id, map[string]any{"command": "true"}))
		results = append(results, toolResult(id, quarter))
	}
	assistant("msg_3", "2026-03-18T00:00:04.000Z", uses...)
	toolResults("2026-03-18T00:00:05.000Z", results...)
	return []byte(b.String())
}

func TestCapsAreDeterministicAndBounded(t *testing.T) {
	t.Parallel()
	path := writeTemp(t, oversized(t))
	events := drain(t, newTestSource(t, fileTranscript(path)))
	requireSameEvents(t, drain(t, newTestSource(t, fileTranscript(path))), events)
	if len(events) != 6 {
		t.Fatalf("got %d events, want session.open and 5 records events", len(events))
	}

	f := transcript.NewFolder(foldOpts)
	for i, e := range events[1:] {
		if len(e.Body) > maxBody {
			t.Errorf("event %d body is %d bytes, over %d", i+2, len(e.Body), maxBody)
		}
		var body struct {
			Records []json.RawMessage `json:"records"`
		}
		if err := json.Unmarshal(e.Body, &body); err != nil {
			t.Fatal(err)
		}
		for _, r := range body.Records {
			if len(r) > maxRecord {
				t.Errorf("event %d has a %d-byte record, over %d", i+2, len(r), maxRecord)
			}
		}
		if _, err := f.Apply(decodeRecords(t, e)); err != nil {
			t.Fatalf("capped records don't fold: %v", err)
		}
	}

	const cutMarker, omitted = "[entire-stream: truncated ", "bytes omitted, over the live stream's"
	for _, c := range []struct {
		seq  int
		want string
		n    int
	}{
		{2, cutMarker, 2}, // text and tool input
		{3, cutMarker, 1}, // tool output
		{4, omitted + " record size limit", 1},
		{6, omitted + " event size limit", 2}, // two of ten outputs bring it under 2 MiB
	} {
		if got := strings.Count(string(events[c.seq-1].Body), c.want); got != c.n {
			t.Errorf("seq %d has %d of %q, want %d", c.seq, got, c.want, c.n)
		}
	}

	r := decodeRecords(t, events[1])[0]
	var blocks []struct {
		Text  string         `json:"text"`
		Input map[string]any `json:"input"`
	}
	if err := json.Unmarshal(r.Content, &blocks); err != nil {
		t.Fatal(err)
	}
	cutText := blocks[0].Text
	if !utf8.ValidString(cutText) || !strings.HasPrefix(cutText, strings.Repeat("a", maxString-1)+"\n\n[entire-stream: truncated") {
		t.Fatalf("cut text does not end at the rune boundary with the marker: ...%q", cutText[maxString-10:])
	}
	if blocks[1].Input["command"] != cutText || blocks[1].Input["n"] != 1.0 {
		t.Fatalf("tool input not cut like the text: n=%v", blocks[1].Input["n"])
	}
}

// An image too big for the record cap is replaced by a note and the
// message's text stays, for Claude's image blocks (through the adapter) and
// Pi's; only a record still over the cap without its images loses its text.
func TestOversizedImagesAreDroppedNotTheText(t *testing.T) {
	big := strings.Repeat("A", 1200<<10) // base64, over maxRecord
	claudeLine, err := json.Marshal(map[string]any{
		typeKey: "user", "timestamp": "2026-03-18T00:00:01.000Z",
		"message": map[string]any{"role": "user", contentKey: []any{
			map[string]any{typeKey: "text", "text": "what is on this screen?"},
			map[string]any{typeKey: "image", "source": map[string]any{typeKey: "base64", "media_type": "image/png", "data": big}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	events := drain(t, newTestSource(t, fileTranscript(writeTemp(t, append(claudeLine, '\n')))))
	if len(events) != 2 {
		t.Fatalf("got %d events, want session.open and one records event", len(events))
	}
	const imageNote = "-byte image omitted, over the live stream's record size limit]"
	body := string(events[1].Body)
	if !strings.Contains(body, "what is on this screen?") || !strings.Contains(body, imageNote) || strings.Contains(body, big[:1024]) {
		t.Fatalf("Claude: want the text kept and the image replaced by a note, got %.300s", body)
	}

	pi := func(text string) transcript.Record {
		return transcript.Record{Op: transcript.OpMessage, ID: text, Role: transcript.TypeUser, Content: json.RawMessage(
			`[{"type":"text","text":"` + text + `"},{"type":"image","data":"` + big + `","mimeType":"image/png"}]`)}
	}
	b, err := encodeRecords([]transcript.Record{pi("look")})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"text":"look"`) || !strings.Contains(string(b), imageNote) || len(b) > maxRecord {
		t.Fatalf("Pi: want the text kept and the image replaced by a note, got %.300s", b)
	}

	// Three records under the record cap, over the event cap together: one
	// image is enough to drop, and every text stays.
	mid := strings.Repeat("B", 800<<10)
	three := []transcript.Record{pi("one"), pi("two"), pi("three")}
	for i := range three {
		three[i].Content = bytes.Replace(three[i].Content, []byte(big), []byte(mid), 1)
	}
	b, err = encodeRecords(three)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(b), "-byte image omitted, over the live stream's event size limit]"); got != 1 || len(b) > maxBody ||
		!strings.Contains(string(b), `"text":"one"`) || !strings.Contains(string(b), `"text":"two"`) || !strings.Contains(string(b), `"text":"three"`) {
		t.Fatalf("event cap: %d images dropped (want 1), %d bytes: %.300s", got, len(b), b)
	}
	for _, r := range three {
		if !bytes.Contains(r.Content, []byte(mid)) {
			t.Fatalf("encodeRecords changed the caller's record %s", r.ID)
		}
	}
}

// A screenshot or an image read by a tool comes back as a tool result. Pi's
// adapter inlines the result into the assistant message's tool_use block,
// with an image-only result's content as JSON in result.output. An oversized
// one is replaced by a note: the assistant's text and the tool call stay.
// (Claude's adapter keeps no image of a tool result: a tool_result whose
// content is an array of blocks has an empty output.)
func TestOversizedToolResultImagesAreDroppedNotTheMessage(t *testing.T) {
	big := strings.Repeat("A", 1200<<10) // base64, over maxRecord
	lines := strings.Join([]string{
		`{"type":"session","version":3,"id":"s1","timestamp":"2026-01-01T00:00:00Z","cwd":"/w"}`,
		`{"type":"message","id":"u1","parentId":null,"timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"take a screenshot"}]}}`,
		`{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"taking one now"},{"type":"toolCall","id":"c1","name":"read","arguments":{"path":"shot.png"}}]}}`,
		`{"type":"message","id":"t1","parentId":"a1","timestamp":"2026-01-01T00:00:03Z","message":{"role":"toolResult","toolCallId":"c1","toolName":"read","content":[{"type":"image","data":"` + big + `","mimeType":"image/png"}],"isError":false}}`,
		"",
	}, "\n")
	tr := fileTranscript(writeTemp(t, []byte(lines)))
	tr.NewAdapter = func() Adapter { return transcript.NewPiAdapter() }
	var last transcript.Record
	for _, e := range recordsEvents(drain(t, newTestSource(t, tr))) {
		if len(e.Body) > maxRecord+1024 {
			t.Fatalf("records event of %d bytes, over the caps", len(e.Body))
		}
		for _, r := range decodeRecords(t, e) {
			if r.ID == "a1" {
				last = r
			}
		}
	}
	var blocks []struct {
		Type   string                 `json:"type"`
		Text   string                 `json:"text"`
		Name   string                 `json:"name"`
		Result *transcript.ToolResult `json:"result"`
	}
	if err := json.Unmarshal(last.Content, &blocks); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 2 || blocks[0].Text != "taking one now" || blocks[1].Type != "tool_use" || blocks[1].Name != "Read" || blocks[1].Result == nil {
		t.Fatalf("want the assistant's text and its tool call kept, got %.300s", last.Content)
	}
	out := blocks[1].Result.Output
	if !strings.Contains(out, "-byte image omitted, over the live stream's record size limit]") || strings.Contains(out, big[:1024]) ||
		blocks[1].Result.Status != transcript.ToolStatusSuccess {
		t.Fatalf("want the result's image replaced by a note, got status %q, output %.300s", blocks[1].Result.Status, out)
	}
}

// Pi's adapter inlines a tool's text output into the assistant message's
// tool_use block. A long one is cut as a result record's output is, so the
// message's text and tool call stay; an output holding images is cut only
// after they are dropped, so no truncated base64 streams.
func TestInlinedToolOutputIsCut(t *testing.T) {
	t.Parallel()
	const marker = "[entire-stream: truncated "
	for _, tc := range []struct {
		name    string
		content string // the toolResult's content
		check   func(t *testing.T, out string)
	}{
		{"2 MiB text", `[{"type":"text","text":"` + strings.Repeat("x", 2<<20) + `"}]`, func(t *testing.T, out string) {
			if out != cut(strings.Repeat("x", 2<<20)) {
				t.Fatalf("want the output cut to %d bytes with the cut marker, got %d bytes ending %q", maxString, len(out), out[max(0, len(out)-80):])
			}
		}},
		{"500 KiB text", `[{"type":"text","text":"` + strings.Repeat("y", 500<<10) + `"}]`, func(t *testing.T, out string) {
			if out != cut(strings.Repeat("y", 500<<10)) {
				t.Fatalf("want the output cut to %d bytes with the cut marker, got %d bytes ending %q", maxString, len(out), out[max(0, len(out)-80):])
			}
		}},
		{"small text", `[{"type":"text","text":"3 files changed"}]`, func(t *testing.T, out string) {
			if out != "3 files changed" {
				t.Fatalf("want a small output unchanged, got %q", out)
			}
		}},
		{"image and a long item", `[{"type":"image","data":"` + strings.Repeat("A", 1200<<10) + `","mimeType":"image/png"},{"type":"resource","blob":"` + strings.Repeat("z", 500<<10) + `"}]`, func(t *testing.T, out string) {
			if !strings.Contains(out, "-byte image omitted, over the live stream's record size limit]") || strings.Contains(out, "AAAA") ||
				!strings.Contains(out, marker) || len(out) > maxString+1024 {
				t.Fatalf("want the image dropped, then the rest cut; got %d bytes: %.200s", len(out), out)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text, call, out := piToolResult(t, tc.content)
			if text != "running it" || call != "bash" {
				t.Fatalf("want the assistant's text and its tool call kept, got text %q, tool %q, output %.200s", text, call, out)
			}
			tc.check(t, out)
		})
	}
}

// piToolResult streams a synthetic Pi session whose one tool call returns
// content, through the CLI's Pi adapter, and returns the assistant message's
// text, its tool call's name and the output inlined there, as streamed.
func piToolResult(t *testing.T, content string) (text, call, output string) {
	t.Helper()
	lines := strings.Join([]string{
		`{"type":"session","version":3,"id":"s1","timestamp":"2026-01-01T00:00:00Z","cwd":"/w"}`,
		`{"type":"message","id":"u1","parentId":null,"timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"run it"}]}}`,
		`{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"running it"},{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"make"}}]}}`,
		`{"type":"message","id":"t1","parentId":"a1","timestamp":"2026-01-01T00:00:03Z","message":{"role":"toolResult","toolCallId":"c1","toolName":"bash","content":` + content + `,"isError":false}}`,
		"",
	}, "\n")
	tr := fileTranscript(writeTemp(t, []byte(lines)))
	tr.NewAdapter = func() Adapter { return transcript.NewPiAdapter() }
	var last transcript.Record
	for _, e := range recordsEvents(drain(t, newTestSource(t, tr))) {
		if len(e.Body) > maxRecord+1024 {
			t.Fatalf("records event of %d bytes, over the caps", len(e.Body))
		}
		for _, r := range decodeRecords(t, e) {
			if r.ID == "a1" {
				last = r
			}
		}
	}
	var blocks []struct {
		Type   string                 `json:"type"`
		Text   string                 `json:"text"`
		Name   string                 `json:"name"`
		Result *transcript.ToolResult `json:"result"`
	}
	if err := json.Unmarshal(last.Content, &blocks); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 2 || blocks[1].Type != "tool_use" || blocks[1].Result == nil {
		t.Fatalf("want a text block and a tool_use block with its result, got %.300s", last.Content)
	}
	return blocks[0].Text, blocks[1].Name, blocks[1].Result.Output
}

// The event cap drops images from the record as the record cap left it:
// text already cut stays cut, and only the image goes.
func TestEventCapDropsImagesFromTheCutRecord(t *testing.T) {
	t.Parallel()
	text, image := strings.Repeat("t", 5<<20), strings.Repeat("I", 500<<10)
	var records []transcript.Record
	for _, id := range []string{"a", "b", "c"} {
		records = append(records, transcript.Record{Op: transcript.OpMessage, ID: id, Role: transcript.TypeUser, Content: json.RawMessage(
			`[{"type":"text","text":"` + text + `"},{"type":"image","data":"` + image + `","mimeType":"image/png"}]`)})
	}
	b, err := encodeRecords(records)
	if err != nil {
		t.Fatal(err)
	}
	body := string(b)
	if len(b) > maxBody || strings.Contains(body, "bytes omitted") ||
		strings.Count(body, "[entire-stream: truncated ") != 3 ||
		strings.Count(body, "-byte image omitted, over the live stream's event size limit]") != 1 {
		t.Fatalf("want three cut texts, one image dropped and no record replaced; got %d bytes, %d cut, %d images dropped, placeholder %v",
			len(b), strings.Count(body, "[entire-stream: truncated "), strings.Count(body, "image omitted"), strings.Contains(body, "bytes omitted"))
	}
}

func TestShrunkTranscriptIsDetected(t *testing.T) {
	data := readFixture(t, fixtures[0])
	half := int64(len(data) / 2)

	t.Run("truncated, then reset", func(t *testing.T) {
		path := writeTemp(t, data)
		s := newTestSource(t, fileTranscript(path))
		n := int64(len(drain(t, s)))
		if err := os.Truncate(path, half); err != nil {
			t.Fatal(err)
		}
		if err := s.ResetTo(n); !shrunk(err) {
			t.Fatalf("ResetTo(%d) on a truncated transcript: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", n, err)
		}
	})
	t.Run("truncated while reading", func(t *testing.T) {
		path := writeTemp(t, data)
		s := newTestSource(t, fileTranscript(path))
		drain(t, s)
		if err := os.Truncate(path, half); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Next(); !shrunk(err) {
			t.Fatalf("Next on a truncated transcript: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", err)
		}
	})
	t.Run("replaced while reading", func(t *testing.T) {
		path := writeTemp(t, data)
		s := newTestSource(t, fileTranscript(path))
		n := int64(len(drain(t, s)))
		// Same content, so only the file identity tells it apart.
		replacement := filepath.Join(filepath.Dir(path), "new.jsonl")
		if err := os.WriteFile(replacement, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, path); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Next(); !shrunk(err) {
			t.Fatalf("Next on a replaced transcript: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", err)
		}
		// Rereading the replacement from line 1 is fine: it has every event.
		if err := s.ResetTo(n); err != nil {
			t.Fatalf("ResetTo(%d) on an equal replacement: %v", n, err)
		}
	})
	t.Run("replaced by a shorter one", func(t *testing.T) {
		path := writeTemp(t, data)
		s := newTestSource(t, fileTranscript(path))
		n := int64(len(drain(t, s)))
		cut := bytes.LastIndexByte(data[:half], '\n') + 1
		if err := os.WriteFile(path+".new", data[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
		if err := s.ResetTo(n); !shrunk(err) {
			t.Fatalf("ResetTo(%d) on a shorter replacement: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", n, err)
		}
	})
}

// shrunk reports whether err is ErrTranscriptShrunk, which must also match
// livestream.ErrSourceChanged so the stream starts again instead of stopping.
func shrunk(err error) bool {
	return errors.Is(err, ErrTranscriptShrunk) && errors.Is(err, livestream.ErrSourceChanged)
}

func TestFormatIncludesTheCLILibrary(t *testing.T) {
	s := newTestSource(t, fileTranscript(fixtures[0]))
	got := s.Format()
	if !strings.HasPrefix(got, Format+" cli@") || strings.HasSuffix(got, "@unknown") || got != s.Format() {
		t.Fatalf("Format() = %q, want %q plus this binary's CLI library version, the same every call", got, Format)
	}
	// A FormatTag sets a transcript's format apart (Codex's two sources of
	// one session), so a stream of the other source starts anew.
	tagged := fileTranscript(fixtures[0])
	tagged.FormatTag = "codex-rollout"
	if got, want := newTestSource(t, tagged).Format(), s.Format()+"+codex-rollout"; got != want {
		t.Fatalf("tagged Format() = %q, want %q", got, want)
	}

	dep := func(replace *debug.Module) *debug.BuildInfo {
		return &debug.BuildInfo{Deps: []*debug.Module{
			{Path: "example.com/other", Version: "v1.0.0"},
			{Path: cliModule, Version: "v0.11.6", Replace: replace},
		}}
	}
	for _, tt := range []struct {
		info *debug.BuildInfo
		want string
	}{
		{dep(nil), Format + " cli@v0.11.6"},
		{dep(&debug.Module{Path: "../cli"}), Format + " cli@v0.11.6=>../cli"},
		{dep(&debug.Module{Path: "github.com/fork/cli", Version: "v0.12.0"}), Format + " cli@v0.11.6=>github.com/fork/cli@v0.12.0"},
		{&debug.BuildInfo{}, Format + " cli@unknown"},
		{nil, Format + " cli@unknown"},
	} {
		if got := formatWith(tt.info); got != tt.want {
			t.Errorf("formatWith = %q, want %q", got, tt.want)
		}
	}
}

func ready(s *source) bool {
	select {
	case <-s.Ready():
		return true
	default:
		return false
	}
}

func TestChangedAndEndedSignalReady(t *testing.T) {
	s := newTestSource(t, fileTranscript(fixtures[0]))
	if ready(s) {
		t.Fatal("Ready signalled before any change")
	}
	s.Changed()
	s.Changed() // never blocks
	if !ready(s) {
		t.Fatal("Changed did not signal Ready")
	}
	if ready(s) {
		t.Fatal("Ready signalled twice for one burst of changes")
	}
	s.Ended()
	if !ready(s) {
		t.Fatal("Ended did not signal Ready")
	}
}

func TestEndedMakesSessionCloseLast(t *testing.T) {
	data := readFixture(t, fixtures[0])
	cut := bytes.LastIndexByte(data[:len(data)/2], '\n') + 1
	path := writeTemp(t, data[:cut])
	s := newTestSource(t, fileTranscript(path))
	whole := drain(t, newTestSource(t, fileTranscript(fixtures[0])))

	got := drain(t, s)
	// Lines written before Ended are all emitted before session.close.
	appendFile(t, path, data[cut:])
	s.Ended()
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got[:len(got)-1], whole)
	if last := got[len(got)-1]; last.Kind != kindClose || string(last.Body) != `{"reason":"ended"}` {
		t.Fatalf("last event %s %s, want session.close {\"reason\":\"ended\"}", last.Kind, last.Body)
	}

	// A reset to session.close produces it again, and only it.
	if err := s.ResetTo(int64(len(got))); err != nil {
		t.Fatal(err)
	}
	requireSameEvents(t, drain(t, s), got[len(got)-1:])

	// Nothing follows, even when the transcript grows.
	appendFile(t, path, data[:cut])
	s.Changed()
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("event after session.close: %v %v %v", e.Kind, ok, err)
	}
}

// TestSignalsRaceWithReads runs the agent layer's calls against the client's
// reads; the race detector checks them.
func TestSignalsRaceWithReads(t *testing.T) {
	data := readFixture(t, fixtures[0])
	path := writeTemp(t, nil)
	s := newTestSource(t, fileTranscript(path))

	var wg sync.WaitGroup
	wg.Go(func() {
		for line := range bytes.Lines(data) {
			if err := appendBytes(path, line); err != nil {
				t.Error(err)
				break
			}
			s.Changed()
		}
		s.Ended()
	})
	var got []livestream.Event
	timeout := time.After(10 * time.Second)
	for len(got) == 0 || got[len(got)-1].Kind != kindClose {
		select {
		case <-s.Ready():
		case <-timeout:
			t.Fatalf("no session.close after %d events", len(got))
		}
		got = append(got, drain(t, s)...)
	}
	wg.Wait()
	whole := drain(t, newTestSource(t, fileTranscript(fixtures[0])))
	requireSameEvents(t, got[:len(got)-1], whole)
}

func TestStartRejectsIncompleteTranscript(t *testing.T) {
	st := NewStarter(livestream.NewClient(livestream.Config{}), Options{})
	for name, tr := range map[string]Transcript{
		"no session ID": {Open: fileTranscript("x").Open, NewAdapter: fileTranscript("x").NewAdapter},
		"no Open":       {SessionID: "s", NewAdapter: fileTranscript("x").NewAdapter},
		"no adapter":    {SessionID: "s", Open: fileTranscript("x").Open},
	} {
		if _, err := st.Start(t.Context(), tr); err == nil {
			t.Errorf("%s: Start succeeded", name)
		}
	}
}

// openShared opens path for reading as the agent packages do, through
// os.Root: on Windows that shares deletion, so the agent (here the test)
// can still rename or replace the file while the source has it open, which
// os.Open's handle forbids.
func openShared(path string) (*os.File, error) {
	return os.OpenInRoot(filepath.Dir(path), filepath.Base(path))
}

// Between reads the transcript is closed where an agent's rename over it
// needs that (parks: Windows, unless the agent never replaces it), and kept
// open elsewhere: either way an append after that is read on, and a
// different file at the path is a replaced transcript.
func TestTranscriptBetweenReads(t *testing.T) {
	for _, neverReplaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("NeverReplaced=%v", neverReplaced), func(t *testing.T) {
			data := readFixture(t, fixtures[0])
			whole := drain(t, newTestSource(t, fileTranscript(fixtures[0])))
			before, _, _ := splitAtMiddleLine(data)
			cut := len(before)

			path := writeTemp(t, data[:cut])
			tr := fileTranscript(path)
			tr.NeverReplaced = neverReplaced
			s := newTestSource(t, tr)
			got := drain(t, s)
			if parked := s.f == nil; parked != s.parks() {
				t.Fatalf("closed after everything in it was read: %v, want %v", parked, s.parks())
			}
			appendFile(t, path, data[cut:])
			requireSameEvents(t, append(got, drain(t, s)...), whole)

			if !s.parks() && runtime.GOOS == "windows" {
				return // held open, it can't be renamed over here (park_windows_test.go)
			}
			replaceFile(t, path, data)
			if _, _, err := s.Next(); !errors.Is(err, ErrTranscriptShrunk) {
				t.Fatalf("Next after the transcript was replaced: %v, want ErrTranscriptShrunk", err)
			}
		})
	}
}

// ResetTo, at a stream's open or resync, tries a transcript it can't open
// for a moment again, as Next does, and reports it once the open has failed
// for the wait.
func TestResetToRetriesAFailedOpen(t *testing.T) {
	path := writeTemp(t, readFixture(t, fixtures[0]))
	fails := 0
	tr := fileTranscript(path)
	tr.Open = func() (*os.File, error) {
		if fails > 0 {
			fails--
			return nil, errors.New("session.jsonl changed while opening")
		}
		return openShared(path)
	}
	s := newTestSource(t, tr)
	fails = 3
	if err := s.ResetTo(2); err != nil || fails != 0 {
		t.Fatalf("ResetTo with 3 failed opens: %v (%d left), want it to retry and succeed", err, fails)
	}
	s.wait = 200 * time.Millisecond
	fails = 1 << 30
	start := time.Now()
	if err := s.ResetTo(2); err == nil || !strings.Contains(err.Error(), "changed while opening") {
		t.Fatalf("ResetTo when the open keeps failing: %v, want the open's error", err)
	}
	if d := time.Since(start); d < s.wait {
		t.Errorf("ResetTo gave up after %v, before the %v wait", d, s.wait)
	}
}

// A transcript rewritten in place while closed between reads, still the same
// file to os.SameFile (as one deleted and recreated where the filesystem
// reuses its inode is), with what was read changed and as much or more after
// it: reading on from the offset would stream another file's bytes, so Next
// reports it shrunk.
func TestRewrittenSameFileIsNotReadOn(t *testing.T) {
	data := readFixture(t, fixtures[0])
	before, _, _ := splitAtMiddleLine(data)
	cut := len(before)
	path := writeTemp(t, data[:cut])
	s := newTestSource(t, fileTranscript(path))
	drain(t, s)
	other := bytes.Clone(data)
	copy(other[cut-8:cut-1], "XXXXXXX")
	if err := os.WriteFile(path, other, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Next(); !errors.Is(err, ErrTranscriptShrunk) || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("Next after the transcript was rewritten in place: %v, want ErrTranscriptShrunk (bytes changed)", err)
	}
}

// A transcript that can't be reopened for a moment (an agent's rename racing
// the open) is tried again soon, without an error, until it has failed for
// the wait; then Next reports it.
func TestReopenFailureIsRetried(t *testing.T) {
	data := readFixture(t, fixtures[0])
	before, _, _ := splitAtMiddleLine(data)
	cut := len(before)
	path := writeTemp(t, data[:cut])
	failing := false
	tr := fileTranscript(path)
	tr.Open = func() (*os.File, error) {
		if failing {
			return nil, errors.New("session.jsonl changed while opening")
		}
		return openShared(path)
	}
	s := newTestSource(t, tr)
	s.wait = time.Hour
	got := drain(t, s)
	failing = true
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("Next while the transcript can't be opened: %v %v %v, want nothing yet", e.Kind, ok, err)
	}
	select {
	case <-s.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("no Ready to try the open again")
	}
	failing = false
	appendFile(t, path, data[cut:])
	requireSameEvents(t, append(got, drain(t, s)...), drain(t, newTestSource(t, fileTranscript(fixtures[0]))))

	s.wait = 0
	failing = true
	if _, _, err := s.Next(); err == nil || !strings.Contains(err.Error(), "changed while opening") {
		t.Fatalf("Next once the wait has passed: %v, want the open's error", err)
	}
}

// A transcript deleted while streamed, kept open between reads or parked,
// is ErrTranscriptGone once the open has failed for the wait: the stream
// stops (nothing to read), not ErrTranscriptShrunk (a new stream it can't
// start).
func TestDeletedTranscriptIsGone(t *testing.T) {
	for _, neverReplaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("NeverReplaced=%v", neverReplaced), func(t *testing.T) {
			path := writeTemp(t, readFixture(t, fixtures[0]))
			tr := fileTranscript(path)
			tr.NeverReplaced = neverReplaced
			s := newTestSource(t, tr)
			s.wait = 0
			drain(t, s)
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			_, _, err := s.Next()
			if !errors.Is(err, ErrTranscriptGone) || errors.Is(err, livestream.ErrSourceChanged) {
				t.Fatalf("Next after the transcript was deleted: %v, want ErrTranscriptGone (not a source change)", err)
			}
		})
	}
}

func TestResumeFormatRequiresExactPreviousFormat(t *testing.T) {
	tr := fileTranscript(fixtures[0])
	tr.FormatTag = "current"
	tr.PreviousFormatTag = "previous"
	tr.NewPreviousAdapter = tr.NewAdapter
	prev := newTestSource(t, fileTranscript(fixtures[0])).Format() + "+previous"
	for _, saved := range []string{prev, "different-redaction+" + tr.PreviousFormatTag, prev + "-other"} {
		s := newTestSource(t, tr)
		want := s.Format()
		if saved == prev {
			want = prev
		}
		s.ResumeFormat(saved)
		if s.Format() != want {
			t.Fatalf("resume %q got %q want %q", saved, s.Format(), want)
		}
	}
}
