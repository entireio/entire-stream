package sessionsource

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// script is a transcript's records by line, which lines can be added to
// while it streams: the adapters scriptTranscript gives read it.
type script struct {
	mu    sync.Mutex
	lines [][]transcript.Record
}

func (s *script) add(t *testing.T, path string, lines ...[]transcript.Record) {
	t.Helper()
	s.mu.Lock()
	s.lines = append(s.lines, lines...)
	s.mu.Unlock()
	appendFile(t, path, []byte(strings.Repeat("{}\n", len(lines))))
}

// scriptAdapter returns, for each line fed, its script's records.
type scriptAdapter struct {
	s *script
	n int
}

func (a *scriptAdapter) Feed(chunk []byte) []transcript.Record {
	a.s.mu.Lock()
	defer a.s.mu.Unlock()
	var out []transcript.Record
	for range bytes.Count(chunk, []byte("\n")) {
		if a.n < len(a.s.lines) {
			out = append(out, a.s.lines[a.n]...)
		}
		a.n++
	}
	return out
}

// lineSize is a script line's size in the transcript ("{}\n"): line i
// starts at offset i*lineSize.
const lineSize = 3

// scriptTranscript writes a transcript of lines' records, a line each, and
// returns it with its script and path.
func scriptTranscript(t *testing.T, id string, lines ...[]transcript.Record) (Transcript, *script, string) {
	t.Helper()
	s := &script{lines: lines}
	path := writeTemp(t, []byte(strings.Repeat("{}\n", len(lines))))
	tr := fileTranscript(path)
	tr.SessionID = id
	tr.NewAdapter = func() Adapter { return &scriptAdapter{s: s} }
	return tr, s, path
}

// user is a user prompt.
func user(id string) []transcript.Record {
	return []transcript.Record{{Op: transcript.OpMessage, ID: id, Role: transcript.TypeUser, Content: textBlock(id + " " + strings.Repeat("u", 20))}}
}

// block is a content block of the test messages.
type block struct {
	Type  string          `json:"type"`
	Text  string          `json:"text,omitempty"`
	ID    string          `json:"id,omitempty"`
	Name  string          `json:"name,omitempty"`
	Input json.RawMessage `json:"input,omitempty"`
}

// assistant is an assistant message of about size bytes of text, with a
// tool call toolUse unless it is empty.
func assistant(id string, size int, toolUse string) []transcript.Record {
	blocks := []block{{Type: transcript.ContentTypeText, Text: id + " " + strings.Repeat("a", size)}}
	if toolUse != "" {
		blocks = append(blocks, block{Type: transcript.ContentTypeToolUse, ID: toolUse, Name: "Tool", Input: json.RawMessage(`{"file_path":"x"}`)})
	}
	return []transcript.Record{{Op: transcript.OpMessage, ID: id, Role: transcript.TypeAssistant, Content: mustMarshal(blocks, nil)}}
}

func result(id, toolUse, output string) []transcript.Record {
	return []transcript.Record{{Op: transcript.OpResult, ID: id, ToolUseID: toolUse, Result: &transcript.ToolResult{Output: output, Status: transcript.ToolStatusSuccess}}}
}

// turn is a user prompt, an assistant message of about size bytes with a
// tool call, and its result: three lines.
func turn(i, size int) [][]transcript.Record {
	u, a, call := fmt.Sprintf("u%d", i), fmt.Sprintf("a%d", i), fmt.Sprintf("t%d", i)
	return [][]transcript.Record{user(u), assistant(a, size, call), result(a, call, "done")}
}

// bodies is the size of events' bodies, as the server counts a session.
func bodies(events []livestream.Event) int64 {
	var n int64
	for _, e := range events {
		n += int64(len(e.Body))
	}
	return n
}

// foldEvents folds the records events, as the server does, failing on a
// record the server would refuse (one that targets a message the stream
// didn't create), and returns the fold and the IDs of the messages the
// records name, in order.
func foldEvents(t *testing.T, events []livestream.Event) (*transcript.Folder, []string) {
	t.Helper()
	f := transcript.NewFolder(foldOpts)
	var ids []string
	for i, e := range events {
		if e.Kind != kindRecords {
			continue
		}
		records := decodeRecords(t, e)
		if _, err := f.Apply(records); err != nil {
			t.Fatalf("event %d (seq %d): the server would refuse it: %v", i, i+1, err)
		}
		for _, r := range records {
			if !slices.Contains(ids, r.ID) {
				ids = append(ids, r.ID)
			}
		}
	}
	return f, ids
}

// requireSameMessages checks that each message of the window (but its
// notice) folds as it does from the whole session.
func requireSameMessages(t *testing.T, window, whole *transcript.Folder, ids []string) {
	t.Helper()
	for _, id := range ids {
		if id == noticeID {
			continue
		}
		got, gotOK := window.Line(id)
		want, wantOK := whole.Line(id)
		if gotOK != wantOK || !bytes.Equal(got, want) {
			t.Errorf("message %s in the window:\ngot  %s\nwant %s", id, got, want)
		}
	}
}

// requireNotice checks that event e is the window's notice.
func requireNotice(t *testing.T, e livestream.Event) {
	t.Helper()
	r := decodeRecords(t, e)
	if len(r) != 1 || r[0].ID != noticeID || r[0].Op != transcript.OpMessage || r[0].Role != transcript.TypeAssistant ||
		!bytes.Contains(r[0].Content, []byte("earlier history isn't shown live")) || !bytes.Contains(r[0].Content, []byte("checkpoint keeps the full session")) {
		t.Fatalf("event %s, want the window's notice", e.Body)
	}
}

// records is a records event's records, none for another kind.
func records(t *testing.T, e livestream.Event) []transcript.Record {
	t.Helper()
	if e.Kind != kindRecords {
		return nil
	}
	return decodeRecords(t, e)
}

// windowed returns a source of tr windowed to budget, with every event it
// has, and the window's start.
func windowed(t *testing.T, tr Transcript, budget int64) (*source, []livestream.Event, int64) {
	t.Helper()
	s := newTestSource(t, tr)
	start, err := s.Window(budget)
	if err != nil {
		t.Fatal(err)
	}
	return s, drain(t, s), start
}

// A session over the budget streams its latest turns that fit, from a
// turn's start: session.open, a notice, then those turns' events, which
// fold as they do from the whole session. The turn before them would not
// have fitted.
func TestWindowStartsAtATurn(t *testing.T) {
	t.Parallel()
	var lines [][]transcript.Record
	for i := range 12 {
		lines = append(lines, turn(i, 1000)...)
	}
	tr, _, _ := scriptTranscript(t, "w1", lines...)
	const budget = 4000
	_, events, start := windowed(t, tr, budget)
	if start <= 1 || (start-1)%3 != 0 {
		t.Fatalf("window starts at line %d, want a turn's first line (1 + a multiple of 3)", start)
	}
	if events[0].Kind != kindOpen {
		t.Fatalf("first event %s", events[0].Kind)
	}
	requireNotice(t, events[1])
	if r := decodeRecords(t, events[2]); r[0].Role != transcript.TypeUser || r[0].ID != fmt.Sprintf("u%d", (start-1)/3) {
		t.Fatalf("the window's first records %+v, want the turn's prompt", r)
	}
	if n := bodies(events); n > budget {
		t.Fatalf("the window's events hold %d bytes, want at most %d", n, budget)
	}
	whole := drain(t, newTestSource(t, tr))
	f, ids := foldEvents(t, events)
	full, _ := foldEvents(t, whole)
	requireSameMessages(t, f, full, ids)
	// The turn before the window's: its events would have taken it past
	// the budget.
	var before int64
	at := (start - 1) * lineSize // the window's first line's offset
	for _, e := range whole {
		if e.Kind == kindRecords && e.Pos > at-3*lineSize && e.Pos <= at {
			before += int64(len(e.Body))
		}
	}
	if share := budget - keptLimit(budget); bodies(events)+before <= share {
		t.Fatalf("the window (%d bytes) leaves out a turn of %d bytes that fits its lines' share %d", bodies(events), before, share)
	}
}

// A turn too large for the budget alone is windowed from a whole message.
func TestWindowFallsBackToAWholeMessage(t *testing.T) {
	t.Parallel()
	lines := [][]transcript.Record{user("u0")}
	for i := range 10 {
		lines = append(lines, assistant(fmt.Sprintf("a%d", i), 1000, ""))
	}
	tr, _, _ := scriptTranscript(t, "w2", lines...)
	_, events, start := windowed(t, tr, 3500)
	if start <= 1 {
		t.Fatalf("window starts at line %d, want after the prompt", start)
	}
	requireNotice(t, events[1])
	if r := decodeRecords(t, events[2]); r[0].Op != transcript.OpMessage || r[0].Role != transcript.TypeAssistant {
		t.Fatalf("the window's first records %+v, want a whole assistant message", r)
	}
	if n := bodies(events); n > 3500 {
		t.Fatalf("the window's events hold %d bytes, want at most 3500", n)
	}
	foldEvents(t, events)
}

// A record that updates a message from before the window (a late tool
// result, usage, a message restated whole as OpenCode's grow) is sent after
// that message's own records, so the message reappears with its latest
// content; the server never sees a record for a message the stream didn't
// create. A message left out and never updated stays out.
func TestPreWindowUpdatesReappearWhole(t *testing.T) {
	t.Parallel()
	grown := assistant("g1", 30, "")
	grown[0].Content = textBlock("g1 grown")
	usage := []transcript.Record{{Op: transcript.OpUsage, ID: "a0", OutputTokens: 42}}
	lines := [][]transcript.Record{
		user("u1"),
		assistant("x1", 10000, ""),  // never updated, the oldest kept: forgotten
		assistant("a1", 2000, "t1"), // its result comes in the window
		assistant("a0", 2000, ""),   // its usage comes in the window
		assistant("g1", 2000, ""),   // restated whole in the window
		user("u2"),                  // the window starts here
		assistant("a2", 50, ""),
		assistant("f1", 19000, ""), // the window's lines' share, with the rest
		result("a1", "t1", "late"),
		usage,
		grown,
		{{Op: transcript.OpDrop, ID: "a2"}},
	}
	tr, _, _ := scriptTranscript(t, "w3", lines...)
	// A budget whose quarter keeps a1, a0 and g1.
	_, events, start := windowed(t, tr, 28000)
	if start != 6 {
		t.Fatalf("window starts at line %d, want 6 (u2)", start)
	}
	// The late result's event, and a1's resent message in the event before.
	var resent, late []transcript.Record
	for i, e := range events {
		if r := records(t, e); len(r) == 1 && r[0].Op == transcript.OpResult && r[0].ID == "a1" {
			late, resent = r, records(t, events[i-1])
		}
	}
	if len(late) != 1 || len(resent) != 1 || resent[0].Op != transcript.OpMessage || resent[0].ID != "a1" {
		t.Fatalf("a1's late result %+v after %+v, want it after a1's message, resent", late, resent)
	}
	f, ids := foldEvents(t, events)
	full, _ := foldEvents(t, drain(t, newTestSource(t, tr)))
	requireSameMessages(t, f, full, ids)
	for _, id := range []string{"a1", "a0", "g1"} {
		if !slices.Contains(ids, id) {
			t.Errorf("message %s did not reappear", id)
		}
	}
	if slices.Contains(ids, "x1") || slices.Contains(ids, "u1") {
		t.Errorf("messages %v, want x1 and u1 left out", ids)
	}
}

// A pre-window message forgotten for the bound on what is kept (a quarter
// of the budget, the oldest first) is not brought back: a record for it is
// not sent.
func TestForgottenPreWindowMessageStaysOut(t *testing.T) {
	t.Parallel()
	lines := [][]transcript.Record{
		user("u1"),
		assistant("a1", 2000, "t1"),
		assistant("a2", 2000, "t2"),
		user("u2"),
	}
	for i := range 4 {
		lines = append(lines, assistant(fmt.Sprintf("f%d", i), 1900, ""))
	}
	lines = append(lines, result("a1", "t1", "late"), result("a2", "t2", "late"))
	tr, _, _ := scriptTranscript(t, "w4", lines...)
	const budget = 12000 // keeps 3000 bytes: a2, not a1 too
	_, events, start := windowed(t, tr, budget)
	if start != 4 {
		t.Fatalf("window starts at line %d, want 4 (u2)", start)
	}
	_, ids := foldEvents(t, events)
	if slices.Contains(ids, "a1") || !slices.Contains(ids, "a2") {
		t.Fatalf("messages %v, want a2 brought back and a1 not", ids)
	}
}

// The model named before the window is sent after the notice, as the
// stream would have it from its config events.
func TestWindowCarriesTheModel(t *testing.T) {
	t.Parallel()
	a := assistant("a1", 2000, "")
	a[0].Usage = &transcript.CallUsage{Model: "m1", OutputTokens: 1}
	tr, _, _ := scriptTranscript(t, "w5", user("u1"), a, user("u2"), assistant("a2", 20, ""))
	_, events, start := windowed(t, tr, 1200)
	if start == 0 {
		t.Fatal("no window")
	}
	if got := kinds(events); !slices.Equal(got[:4], []string{kindOpen, kindRecords, kindConfig, kindRecords}) {
		t.Fatalf("kinds %v, want open, notice, config, records", got)
	}
	if m := configModel(t, events[2]); m != "m1" {
		t.Fatalf("config model %q, want m1", m)
	}
}

// A history within the budget is not windowed: the events are those of the
// whole transcript.
func TestNoWindowWhenTheHistoryFits(t *testing.T) {
	t.Parallel()
	for _, path := range allFixtures {
		tr := fileTranscript(path)
		_, events, start := windowed(t, tr, 1<<30)
		if start != 0 {
			t.Fatalf("%s: window at %d, want none", path, start)
		}
		requireSameEvents(t, events, drain(t, newTestSource(t, tr)))
	}
}

// A windowed stream is as deterministic as a whole one: ResetTo(n) gives
// the events from n of a straight read, on the same source or on a new one
// given the window's start (a resume). Its records, a real Claude session's,
// fold without a record the server would refuse.
func TestWindowResetToEverySeqEqualsStraightRead(t *testing.T) {
	t.Parallel()
	for _, path := range allFixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()
			tr := fileTranscript(path)
			whole := drain(t, newTestSource(t, tr))
			budget := bodies(whole) / 3
			s, straight, start := windowed(t, tr, budget)
			if start == 0 {
				t.Fatal("no window")
			}
			requireNotice(t, straight[1])
			f, ids := foldEvents(t, straight)
			full, _ := foldEvents(t, whole)
			requireSameMessages(t, f, full, ids)
			again := newTestSource(t, tr)
			again.SetWindow(start, budget)
			for n := int64(1); n <= int64(len(straight))+1; n++ {
				for _, src := range []*source{s, again} {
					if err := src.ResetTo(n); err != nil {
						t.Fatalf("ResetTo(%d): %v", n, err)
					}
					requireSameEvents(t, drain(t, src), straight[n-1:])
				}
			}
		})
	}
}

// The window is reported once, when it is made, with the budget.
func TestWindowIsReportedOnce(t *testing.T) {
	t.Parallel()
	var lines [][]transcript.Record
	for i := range 30 {
		lines = append(lines, turn(i, 50<<10)...)
	}
	tr, _, _ := scriptTranscript(t, "w6", lines...)
	var mu sync.Mutex
	var reports []string
	s := newTestSource(t, tr)
	s.report = func(line string) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, line)
	}
	if _, err := s.Window(1 << 20); err != nil {
		t.Fatal(err)
	}
	drain(t, s)
	if err := s.ResetTo(3); err != nil {
		t.Fatal(err)
	}
	drain(t, s)
	want := []string{"session w6: over the live size limit; streaming on with the latest 1 MiB (the checkpoint keeps the full session)"}
	if !slices.Equal(reports, want) {
		t.Fatalf("reports %q, want %q", reports, want)
	}
}

// capIngest is entire-api's ingest with its session size limit: each
// session's current stream (a newer stream replaces it), events stored once
// in seq order, and a POST that would take the stream's event bodies past
// max refused whole with 413 session_too_large.
type capIngest struct {
	max int

	mu      sync.Mutex
	streams map[string][]string           // by session, each stream once
	events  map[string][]livestream.Event // by session, the current stream's
	refused map[string]int                // by session, 413s answered
}

func newCapIngest(t *testing.T, limit int) (*capIngest, string) {
	t.Helper()
	in := &capIngest{max: limit, streams: map[string][]string{}, events: map[string][]livestream.Event{}, refused: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", in.handle)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return in, srv.URL
}

func (in *capIngest) handle(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []struct {
			Seq  int64           `json:"seq"`
			Kind string          `json:"kind"`
			Body json.RawMessage `json:"body"`
		} `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	id, stream := r.PathValue("session"), r.PathValue("stream")
	w.Header().Set("Content-Type", "application/json")
	if s := in.streams[id]; len(s) == 0 || s[len(s)-1] < stream {
		in.streams[id] = append(in.streams[id], stream)
		in.events[id] = nil
	} else if s[len(s)-1] > stream {
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprint(w, `{"code":"stream_superseded","error":"superseded"}`)
		return
	}
	stored := in.events[id]
	size := int(bodies(stored))
	var fresh []livestream.Event
	for _, e := range req.Events {
		if e.Seq == int64(len(stored)+len(fresh)+1) {
			fresh = append(fresh, livestream.Event{Kind: e.Kind, Body: e.Body})
			size += len(e.Body)
		}
	}
	if size > in.max {
		in.refused[id]++
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_, _ = fmt.Fprint(w, `{"code":"session_too_large","error":"over the limit"}`)
		return
	}
	in.events[id] = append(stored, fresh...)
	_, _ = fmt.Fprintf(w, `{"ack":%d}`, len(in.events[id]))
}

func (in *capIngest) state(id string) (streams int, events []livestream.Event, refused int) {
	in.mu.Lock()
	defer in.mu.Unlock()
	return len(in.streams[id]), slices.Clone(in.events[id]), in.refused[id]
}

// End to end, with entire-api's size limit: a session and its subagent's
// each grow past the limit live, are refused, and stream on, each on a new
// stream with its latest history and the notice. Every event of a stream
// is stored once, and the records fold without a record the server would
// refuse. The window is reported once per stream.
func TestTooLargeSessionStreamsOnWindowed(t *testing.T) {
	t.Parallel()
	in, url := newCapIngest(t, 12000)
	var mu sync.Mutex
	var reports []string
	report := func(line string) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, line)
	}
	client := livestream.NewClient(livestream.Config{Credentials: budgetCredentials{url: url}, FlushDelay: time.Millisecond, WindowBudget: 6000, Report: report})
	t.Cleanup(client.Close)
	starter := NewStarter(client, Options{Report: report})

	const root, child = "r1", "r1:agent:c1"
	rootTr, rootScript, rootPath := scriptTranscript(t, root, turn(0, 500)...)
	childTr, childScript, childPath := scriptTranscript(t, child, turn(0, 500)...)
	childTr.ParentSessionID = root
	var sessions []Session
	for _, tr := range []Transcript{rootTr, childTr} {
		sess, err := starter.Start(t.Context(), tr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sess.Stop)
		sessions = append(sessions, sess)
	}
	for i := 1; i <= 15; i++ {
		rootScript.add(t, rootPath, turn(i, 1000)...)
		childScript.add(t, childPath, turn(i, 1000)...)
		for _, sess := range sessions {
			sess.Changed()
			if err := sess.Flush(t.Context()); err != nil {
				t.Fatalf("Flush after turn %d: %v", i, err)
			}
		}
	}
	for _, id := range []string{root, child} {
		streams, events, refused := in.state(id)
		if refused == 0 || streams < 2 {
			t.Fatalf("%s: %d streams, %d refusals, want a refusal and a new stream", id, streams, refused)
		}
		if events[0].Kind != kindOpen {
			t.Fatalf("%s: first event %s", id, events[0].Kind)
		}
		requireNotice(t, events[1])
		_, ids := foldEvents(t, events)
		if !slices.Contains(ids, "a15") || slices.Contains(ids, "a1") {
			t.Fatalf("%s: messages %v, want the latest turns only", id, ids)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{root, child} {
		want := "session " + id + ": over the live size limit; streaming on with the latest 6000 bytes (the checkpoint keeps the full session)"
		streams, _, _ := in.state(id)
		if n := countOf(reports, want); n != streams-1 {
			t.Errorf("%q reported %d times, want once per windowed stream (%d)", want, n, streams-1)
		}
	}
	for _, r := range reports {
		if strings.Contains(r, "stopped") {
			t.Errorf("report %q, want no stop", r)
		}
	}
}

// A session whose history is over the budget when its stream starts
// streams whole: only the server's refusal windows a stream, and its
// history is read once.
func TestNewStreamOverTheBudgetStreamsWhole(t *testing.T) {
	t.Parallel()
	in, url := newCapIngest(t, 1<<30)
	var mu sync.Mutex
	var reports []string
	report := func(line string) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, line)
	}
	client := livestream.NewClient(livestream.Config{Credentials: budgetCredentials{url: url}, FlushDelay: time.Millisecond, WindowBudget: 2000, Report: report})
	t.Cleanup(client.Close)
	var lines [][]transcript.Record
	for i := range 10 {
		lines = append(lines, turn(i, 1000)...)
	}
	tr, _, _ := scriptTranscript(t, "n1", lines...)
	sess, err := NewStarter(client, Options{Report: report}).Start(t.Context(), tr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sess.Stop)
	if err := sess.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	streams, events, refused := in.state("n1")
	if streams != 1 || refused != 0 {
		t.Fatalf("%d streams, %d refusals, want one stream", streams, refused)
	}
	whole := drain(t, newTestSource(t, tr))
	if len(events) != len(whole) {
		t.Fatalf("stored %d events, want the whole session's %d", len(events), len(whole))
	}
	for i := 1; i < len(whole); i++ { // session.open's fields depend on the options
		if events[i].Kind != whole[i].Kind || !bytes.Equal(events[i].Body, whole[i].Body) {
			t.Fatalf("event %d %s %.80s, want %s %.80s", i+1, events[i].Kind, events[i].Body, whole[i].Kind, whole[i].Body)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 0 {
		t.Fatalf("reports %q, want none", reports)
	}
}

func countOf(lines []string, s string) int {
	n := 0
	for _, l := range lines {
		if l == s {
			n++
		}
	}
	return n
}

// A closed source drops its window's kept records, and tells the same
// position.
func TestCloseReleasesWhatWasRead(t *testing.T) {
	t.Parallel()
	var lines [][]transcript.Record
	for i := range 12 {
		lines = append(lines, turn(i, 2000)...)
	}
	tr, _, _ := scriptTranscript(t, "w7", lines...)
	s := newTestSource(t, tr)
	if _, err := s.Window(20000); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Next(); !ok || err != nil {
		t.Fatalf("Next: %v %v", ok, err)
	}
	if _, ok, err := s.Next(); !ok || err != nil { // the notice: its line's records pending
		t.Fatalf("Next: %v %v", ok, err)
	}
	pos := s.Position()
	s.mu.Lock()
	held := s.win != nil && len(s.win.kept) > 0
	s.mu.Unlock()
	if !held {
		t.Fatal("the source keeps no records before close: the test no longer checks the release")
	}
	s.close()
	if s.win != nil {
		t.Fatal("a closed source still holds its window's kept records")
	}
	if got := s.Position(); got != pos {
		t.Fatalf("Position after close %d, want %d", got, pos)
	}
}

// A transcript the agent rewrites in place (Droid's header line) may change
// line 1's length between a windowed stream's run and its resume: the
// resumed stream gives the same events from its last ack on, the window
// starting at the same line, and the server takes them after what it has.
func TestWindowResumesAfterTheHeaderIsRewritten(t *testing.T) {
	t.Parallel()
	lines := [][]transcript.Record{nil} // the header: no records
	for i := range 12 {
		lines = append(lines, turn(i, 1000)...)
	}
	s := &script{lines: lines}
	body := strings.Repeat("{}\n", len(lines)-1)
	header := `{"title":"` + strings.Repeat("x", 40) + `"}` + "\n"
	path := writeTemp(t, []byte(header+body))
	tr := fileTranscript(path)
	tr.SessionID = "d1"
	tr.RewritesInPlace = true
	tr.NewAdapter = func() Adapter { return &scriptAdapter{s: s} }

	_, straight, start := windowed(t, tr, 4000)
	if start == 0 {
		t.Fatal("no window")
	}
	for _, title := range []string{strings.Repeat("y", 39), strings.Repeat("z", 45)} { // shorter, then longer
		if err := os.WriteFile(path, []byte(`{"title":"`+title+`"}`+"\n"+body), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, lastAck := range []int64{1, 2, 4, int64(len(straight)) - 1} {
			again := newTestSource(t, tr)
			again.SetWindow(start, 4000)
			if err := again.ResetTo(lastAck + 1); err != nil {
				t.Fatalf("ResetTo(%d): %v", lastAck+1, err)
			}
			got := drain(t, again)
			requireSameEvents(t, got, straight[lastAck:])
			foldEvents(t, append(slices.Clone(straight[:lastAck]), got...))
		}
	}
}

// bigBlocks is message content of four 200 KiB text blocks (each under the
// string cap), with a tool call toolUse unless it is empty: about 800 KB.
func bigBlocks(toolUse string) json.RawMessage {
	var bs []block
	for range 4 {
		bs = append(bs, block{Type: transcript.ContentTypeText, Text: strings.Repeat("z", 200<<10)})
	}
	if toolUse != "" {
		bs = append(bs, block{Type: transcript.ContentTypeToolUse, ID: toolUse, Name: "Tool", Input: json.RawMessage(`{}`)})
	}
	return mustMarshal(bs, nil)
}

// grownMessage is the lines of an assistant message of bigBlocks content,
// created then appended to, n records in all, its last with a tool call
// toolUse unless it is empty.
func grownMessage(id string, n int, toolUse string) [][]transcript.Record {
	lines := [][]transcript.Record{{{Op: transcript.OpMessage, ID: id, Role: transcript.TypeAssistant, Content: bigBlocks("")}}}
	for i := 1; i < n; i++ {
		call := ""
		if i == n-1 {
			call = toolUse
		}
		lines = append(lines, []transcript.Record{{Op: transcript.OpAppend, ID: id, Content: bigBlocks(call)}})
	}
	return lines
}

// A message before the window brought back by a late record is resent in
// records events of its own, within the event cap: its records are capped
// as they were in the whole stream (here not at all), not replaced by a
// placeholder for sharing one event, which would drop its tool call and
// orphan the result.
func TestPreWindowMessageResentWithinTheEventCap(t *testing.T) {
	t.Parallel()
	const big = "big"
	lines := [][]transcript.Record{user("u0")}
	// An older message, too large to keep with big: forgotten first.
	lines = append(lines, grownMessage("old", 5, "")...)
	lines = append(lines, grownMessage(big, 3, "tl")...) // its tool call in its last record
	for i := 1; i <= 8; i++ {
		lines = append(lines, user(fmt.Sprintf("u%d", i)),
			[]transcript.Record{{Op: transcript.OpMessage, ID: fmt.Sprintf("a%d", i), Role: transcript.TypeAssistant, Content: bigBlocks("")}})
	}
	lines = append(lines, result(big, "tl", "late"))
	tr, _, _ := scriptTranscript(t, "k1", lines...)
	const budget = 10 << 20
	_, events, start := windowed(t, tr, budget)
	if start != 10 {
		t.Fatalf("window starts at line %d, want 10 (u1, after big)", start)
	}
	for i, e := range events {
		if len(e.Body) > maxBody {
			t.Fatalf("event %d holds %d bytes, over the event cap", i, len(e.Body))
		}
	}
	f, ids := foldEvents(t, events)
	if !slices.Contains(ids, big) {
		t.Fatal("big did not reappear")
	}
	full, _ := foldEvents(t, drain(t, newTestSource(t, tr)))
	requireSameMessages(t, f, full, ids)
	if n := bodies(events); n > budget {
		t.Fatalf("the window's events hold %d bytes, want at most %d", n, budget)
	}
}

// The records resent for messages before the window count in its budget:
// a window whose late records bring back many messages still fits it.
func TestWindowWithWhatItResendsFitsTheBudget(t *testing.T) {
	t.Parallel()
	var lines [][]transcript.Record
	lines = append(lines, user("u0"))
	for i := range 10 {
		lines = append(lines, assistant(fmt.Sprintf("a%d", i), 2000, fmt.Sprintf("t%d", i)))
	}
	lines = append(lines, user("u1"))
	for i := range 10 {
		lines = append(lines, result(fmt.Sprintf("a%d", i), fmt.Sprintf("t%d", i), "late"))
	}
	for i := 2; i < 6; i++ {
		lines = append(lines, turn(i, 1000)...)
	}
	tr, _, _ := scriptTranscript(t, "k2", lines...)
	const budget = 8000
	_, events, start := windowed(t, tr, budget)
	if start == 0 {
		t.Fatal("no window")
	}
	if n := bodies(events); n > budget {
		t.Fatalf("the window's events hold %d bytes, want at most %d", n, budget)
	}
	foldEvents(t, events)
}

// Choosing a window remembers a bounded number of candidate starts, however
// many lines the transcript has; the start it finds is still the earliest
// that fits, to within budget/maxCandidates bytes.
func TestWindowCandidatesAreBounded(t *testing.T) {
	t.Parallel()
	const budget = 1 << 20
	var c candidates
	c.gap = max(budget/maxCandidates, 1)
	var total int64
	for line := int64(1); line <= 200000; line++ {
		c.add(line, total)
		total += 37
		c.trim(total - budget)
		if len(c.list) > maxCandidates+1 {
			t.Fatalf("%d candidates after %d lines, want at most %d", len(c.list), line, maxCandidates+1)
		}
	}
	first := c.list[0]
	if total-first.before > budget || total-first.before < budget-c.gap-37 {
		t.Fatalf("earliest candidate leaves %d bytes, want within %d of the budget %d", total-first.before, c.gap+37, budget)
	}
}

// A session stopping gives up choosing a window promptly, instead of
// reading the transcript to its end.
func TestWindowGivesUpWhenTheSessionStops(t *testing.T) {
	t.Parallel()
	var lines [][]transcript.Record
	for i := range 2000 {
		lines = append(lines, turn(i, 100)...)
	}
	tr, _, path := scriptTranscript(t, "k3", lines...)
	s := newTestSource(t, tr)
	s.abort()
	if _, err := s.Window(1000); !errors.Is(err, errStopped) {
		t.Fatalf("Window after abort: %v, want it stopped", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if s.bytesRead >= info.Size() {
		t.Fatalf("read %d bytes of %d, want it to give up before the end", s.bytesRead, info.Size())
	}
}

// A transcript the agent rewrites while the window is chosen (Droid's
// header) is scanned again: the window is chosen, not given up for none,
// and it is the one a scan of the rewritten transcript gives.
func TestWindowScansAgainAfterARewrite(t *testing.T) {
	t.Parallel()
	var lines [][]transcript.Record
	lines = append(lines, nil) // the header
	for i := range 100 {
		lines = append(lines, turn(i, 1000)...)
	}
	pad := `{"p":"` + strings.Repeat("p", 1000) + `"}` + "\n" // past a read's 64 KiB
	body := strings.Repeat(pad, len(lines)-1)
	path := writeTemp(t, []byte(`{"title":"a"}`+"\n"+body))
	s := &script{lines: lines}
	var once sync.Once
	tr := fileTranscript(path)
	tr.SessionID = "k4"
	tr.RewritesInPlace = true
	feeds := 0
	tr.NewAdapter = func() Adapter {
		return feedHook{a: &scriptAdapter{s: s}, hook: func() {
			feeds++
			if feeds == 20 { // in the first scan
				once.Do(func() {
					if err := os.WriteFile(path, []byte(`{"title":"a generated title"}`+"\n"+body), 0o600); err != nil {
						t.Error(err)
					}
				})
			}
		}}
	}
	src := newTestSource(t, tr)
	start, err := src.Window(20000)
	if err != nil {
		t.Fatalf("Window: %v", err)
	}
	_, _, want := windowed(t, tr, 20000)
	if start == 0 || start != want {
		t.Fatalf("window at line %d, want %d", start, want)
	}
}

// feedHook calls hook before each Feed of its adapter.
type feedHook struct {
	a    Adapter
	hook func()
}

func (f feedHook) Feed(chunk []byte) []transcript.Record {
	f.hook()
	return f.a.Feed(chunk)
}

// A windowed stream resumes from any state a run may leave saved: an ack
// at each of its events, with the server holding the events up to it or
// all of them (a crash saves an ack behind the server's). Each resume, on
// the same stream, leaves the server holding the windowed stream's events
// once each, in order, with what the session grew by since, its pre-window
// messages brought back as a straight read brings them back.
func TestWindowedStreamResumesFromEverySavedState(t *testing.T) {
	t.Parallel()
	const id, budget = "e1", 28000
	grown := assistant("g1", 30, "")
	grown[0].Content = textBlock("g1 grown")
	tr, sc, path := scriptTranscript(t, id,
		user("u1"),
		assistant("x1", 10000, ""),
		assistant("a1", 2000, "t1"), // its result comes in the window
		assistant("g1", 2000, ""),   // restated whole in the window
		user("u2"),
		assistant("a2", 50, ""),
		assistant("f1", 19000, ""),
		result("a1", "t1", "late"),
		grown,
	)
	in, url := newCapIngest(t, 30000) // the whole session is refused, its window not
	dir := t.TempDir()
	cfg := livestream.Config{Credentials: budgetCredentials{url: url}, FlushDelay: time.Millisecond, WindowBudget: budget, StateDir: dir}
	run := func() {
		t.Helper()
		client := livestream.NewClient(cfg)
		defer client.Close()
		sess, err := NewStarter(client, Options{}).Start(t.Context(), tr)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Stop()
		if err := sess.Flush(t.Context()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	run()
	streams, first, refused := in.state(id)
	if streams != 2 || refused == 0 {
		t.Fatalf("%d streams, %d refusals, want the whole one refused and a windowed one", streams, refused)
	}
	statePath := filepath.Join(dir, id+".json")
	var saved map[string]any
	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	var win struct {
		Window int64 `json:"window"`
		Budget int64 `json:"budget"`
	}
	if err := json.Unmarshal(data, &win); err != nil {
		t.Fatal(err)
	}
	start := win.Window
	if start == 0 || win.Budget != budget {
		t.Fatalf("saved state %s, want a window made for %d", data, budget)
	}

	// The session grows after the run; every resume sends that too.
	sc.add(t, path, assistant("z1", 10, ""))
	src := newTestSource(t, tr)
	src.SetWindow(start, budget)
	if err := src.ResetTo(1); err != nil {
		t.Fatal(err)
	}
	want := drain(t, src)
	requireNotice(t, want[1])
	if len(want) != len(first)+1 {
		t.Fatalf("a straight read has %d events, want the run's %d and z1's", len(want), len(first))
	}
	check := func(what string, got []livestream.Event) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: the server holds %d events, want %d", what, len(got), len(want))
		}
		for i := 1; i < len(want); i++ { // session.open's fields depend on the options
			if got[i].Kind != want[i].Kind || !bytes.Equal(got[i].Body, want[i].Body) {
				t.Fatalf("%s: event %d %s %.80s, want %s %.80s", what, i+1, got[i].Kind, got[i].Body, want[i].Kind, want[i].Body)
			}
		}
	}
	for ack := range len(first) + 1 {
		for _, serverHasAll := range []bool{false, true} {
			held := first[:ack]
			if serverHasAll {
				held = first
			}
			in.mu.Lock()
			in.events[id] = slices.Clone(held)
			in.mu.Unlock()
			saved["lastAck"], saved["lastSeq"] = ack, ack
			data, err := json.Marshal(saved)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(statePath, data, 0o600); err != nil {
				t.Fatal(err)
			}
			run()
			streams, got, _ := in.state(id)
			what := fmt.Sprintf("resumed at ack %d, the server holding %d events", ack, len(held))
			if streams != 2 {
				t.Fatalf("%s: %d streams, want the windowed stream resumed", what, streams)
			}
			check(what, got)
		}
	}
}
