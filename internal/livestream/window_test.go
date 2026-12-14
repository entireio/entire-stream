package livestream_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// windowSource is a deterministic Windower over session.open and a growing
// list of records events: a window leaves out the oldest records, puts a
// notice after session.open, and its start is the index of its first record.
type windowSource struct {
	mu      sync.Mutex
	records []livestream.Event
	start   int     // the window's start: records[start:] are streamed
	next    int     // index into view() of the event Next returns
	budgets []int64 // the budgets Window was asked for, in order
	sets    []int64 // the starts SetWindow was given, in order
	changed bool    // the next Next reports ErrSourceChanged
	ready   chan struct{}
}

var _ livestream.Windower = (*windowSource)(nil)

const (
	kindRecords  = "records"
	codeTooLarge = "session_too_large"
)

func newWindowSource(records ...livestream.Event) *windowSource {
	return &windowSource{records: records, ready: make(chan struct{}, 1)}
}

func noticeEvent(start int) livestream.Event {
	return livestream.Event{Kind: kindRecords, TS: t0, Body: json.RawMessage(fmt.Sprintf(`{"notice":%d}`, start))}
}

// view is the events of the stream the current window gives.
func (w *windowSource) view() []livestream.Event {
	out := []livestream.Event{openEvent()}
	if w.start > 0 {
		out = append(out, noticeEvent(w.start))
	}
	return append(out, w.records[w.start:]...)
}

func (w *windowSource) Window(budget int64) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.budgets = append(w.budgets, budget)
	size := int64(len(openEvent().Body) + len(noticeEvent(len(w.records)).Body))
	w.start = len(w.records)
	for w.start > 0 && size+int64(len(w.records[w.start-1].Body)) <= budget {
		w.start--
		size += int64(len(w.records[w.start].Body))
	}
	if w.start == len(w.records) && w.start > 0 {
		w.start-- // the latest record, even over the budget
	}
	w.next = 0
	return int64(w.start), nil
}

func (w *windowSource) SetWindow(start, _ int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sets = append(w.sets, start)
	w.start = int(start)
}

func (w *windowSource) ResetTo(seq int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if seq < 1 || seq-1 > int64(len(w.view())) {
		return fmt.Errorf("window source: seq %d is beyond its events: %w", seq, livestream.ErrSourceChanged)
	}
	w.next = int(seq - 1)
	return nil
}

func (w *windowSource) Next() (livestream.Event, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.changed {
		w.changed = false
		return livestream.Event{}, false, fmt.Errorf("window source: %w", livestream.ErrSourceChanged)
	}
	v := w.view()
	if w.next >= len(v) {
		return livestream.Event{}, false, nil
	}
	w.next++
	return v[w.next-1], true, nil
}

func (w *windowSource) Ready() <-chan struct{} { return w.ready }
func (w *windowSource) Format() string         { return "window/1" }

func (w *windowSource) add(events ...livestream.Event) {
	w.mu.Lock()
	w.records = append(w.records, events...)
	w.mu.Unlock()
	select {
	case w.ready <- struct{}{}:
	default:
	}
}

// changeOnce makes the next Next report ErrSourceChanged, as a source whose
// input was replaced does.
func (w *windowSource) changeOnce() {
	w.mu.Lock()
	w.changed = true
	w.mu.Unlock()
}

func (w *windowSource) asked() (budgets, sets []int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.budgets), slices.Clone(w.sets)
}

// padded returns n records events, numbered from first, each with a body of
// about 100 bytes.
func padded(first, n int) []livestream.Event {
	var out []livestream.Event
	for i := first; i < first+n; i++ {
		out = append(out, bigEvent(i, 80))
	}
	return out
}

func withWindowBudget(n int64) option {
	return func(c *livestream.Config) { c.WindowBudget = n }
}

// streamSize is the body bytes of session id's stored events.
func (fs *fakeServer) streamSize(id string) int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return bodyBytes(fs.session(id).events)
}

// A stream refused for size (413 session_too_large) is not stopped: the
// session starts again on a new stream that carries the latest history
// within the window budget, after a notice, and keeps streaming. Every
// event of the new stream is stored once, in order.
func TestTooLargeRestartsWithAWindow(t *testing.T) {
	h := newHarness(t, withWindowBudget(1000))
	h.fs.setMaxBytes(2000)
	src := newWindowSource(padded(1, 5)...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := h.fs.streamID("s1")
	src.add(padded(6, 25)...) // past the limit: refused
	if err := s.Flush(t.Context()); err != nil {
		t.Fatalf("Flush after the session grew past the limit: %v", err)
	}
	if h.fs.streamID("s1") == first {
		t.Fatal("the session is still on its first stream, want a new one")
	}
	budgets, _ := src.asked()
	if want := []int64{1000}; !slices.Equal(budgets, want) {
		t.Fatalf("window budgets %v, want %v (the restart only: the stream started whole)", budgets, want)
	}
	src.mu.Lock()
	want := src.view()
	src.mu.Unlock()
	if want[1].Kind != kindRecords || !strings.Contains(string(want[1].Body), "notice") {
		t.Fatalf("the window has no notice: %v", want[1])
	}
	checkStored(t, h.fs, "s1", want)
	if size := h.fs.streamSize("s1"); size > 1000 {
		t.Errorf("the new stream holds %d bytes, want at most the budget", size)
	}
	if h.reported("stopped") {
		t.Errorf("reports %q, want no stop", h.reports)
	}
	// It keeps streaming.
	src.add(padded(31, 2)...)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	src.mu.Lock()
	want = src.view()
	src.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
}

// A session over the budget when its stream starts is sent whole: only a
// session_too_large refusal windows it (the server may compact it instead).
// So is the new stream of a source that changed.
func TestNewStreamOverTheBudgetStartsWhole(t *testing.T) {
	h := newHarness(t, withWindowBudget(1000))
	src := newWindowSource(padded(1, 40)...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	src.mu.Lock()
	start, want := src.start, src.view()
	src.mu.Unlock()
	if start != 0 {
		t.Fatalf("window at %d over a session past the budget, want none", start)
	}
	checkStored(t, h.fs, "s1", want)
	first := h.fs.streamID("s1")

	src.changeOnce() // its next read reports ErrSourceChanged
	src.add(padded(41, 2)...)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.fs.streamID("s1") == first {
		t.Fatal("the source changed and the session is still on its first stream")
	}
	src.mu.Lock()
	want = src.view()
	src.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
	if budgets, _ := src.asked(); len(budgets) != 0 {
		t.Errorf("window budgets %v, want no window", budgets)
	}
}

// A window the server refuses for size too is halved, and tried again.
func TestTooLargeWindowIsHalved(t *testing.T) {
	h := newHarness(t, withWindowBudget(1600))
	h.fs.setMaxBytes(500)
	src := newWindowSource(padded(1, 40)...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	budgets, _ := src.asked()
	if want := []int64{1600, 800, 400}; !slices.Equal(budgets, want) {
		t.Fatalf("window budgets %v, want %v", budgets, want)
	}
	src.mu.Lock()
	want := src.view()
	src.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
}

// After three halvings refused too, the stream stops, as it did before
// windows, saying the session is too large.
func TestTooLargeGivesUpAfterThreeHalvings(t *testing.T) {
	h := newHarness(t, withWindowBudget(1600))
	h.fs.setMaxBytes(60) // not even session.open and one record
	src := newWindowSource(padded(1, 40)...)
	s := h.open("s1", src)
	err := waitDone(t, s)
	se := serverError(err)
	if se == nil || se.StatusCode != http.StatusRequestEntityTooLarge || se.Code != codeTooLarge {
		t.Fatalf("stream error %v, want the 413 session_too_large refusal", err)
	}
	if !strings.Contains(err.Error(), "checkpoint keeps the full record") || !strings.Contains(err.Error(), "latest 200 bytes") {
		t.Errorf("error %q, want it to say the checkpoint keeps the session and the last window tried", err)
	}
	budgets, _ := src.asked()
	if want := []int64{1600, 800, 400, 200}; !slices.Equal(budgets, want) {
		t.Fatalf("window budgets %v, want %v: three halvings, then stop", budgets, want)
	}
	if !h.reported("live stream s1 stopped") {
		t.Errorf("reports %q, want the stop", h.reports)
	}
}

// A windowed stream that went live and later grew past the limit again
// gets a new window at the full budget, not a halved one: its window fitted.
func TestLiveGrowthPastTheLimitAgainGetsAFullWindow(t *testing.T) {
	h := newHarness(t, withWindowBudget(1000))
	h.fs.setMaxBytes(2000)
	src := newWindowSource(padded(1, 5)...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		src.add(padded(10+i*25, 25)...)
		if err := s.Flush(t.Context()); err != nil {
			t.Fatalf("Flush %d: %v", i, err)
		}
	}
	budgets, _ := src.asked()
	if len(budgets) < 3 {
		t.Fatalf("window budgets %v, want a window at each refusal", budgets)
	}
	for _, b := range budgets {
		if b != 1000 {
			t.Fatalf("window budgets %v, want each at the full budget", budgets)
		}
	}
	src.mu.Lock()
	want := src.view()
	src.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
}

// A windowed stream's start is saved with it, and a new client resumes the
// same stream with the same window: nothing is sent twice or left out.
func TestWindowedStreamResumes(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir), withWindowBudget(1000))
	h.fs.setMaxBytes(2000) // the whole session is refused, its window not
	src := newWindowSource(padded(1, 40)...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Stop()
	src.mu.Lock()
	start := src.start
	src.mu.Unlock()
	saved := readState(t, dir)["s1"]
	if saved.Window != int64(start) || start == 0 {
		t.Fatalf("saved window %d, want %d", saved.Window, start)
	}
	stream := h.fs.streamID("s1")

	h.restart()
	again := newWindowSource(padded(1, 40)...)
	again.add(padded(41, 3)...)
	s = h.open("s1", again)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	budgets, sets := again.asked()
	if len(budgets) != 0 || !slices.Equal(sets, []int64{int64(start)}) {
		t.Fatalf("resume asked windows %v and set %v, want no new window and the saved start %d", budgets, sets, start)
	}
	if h.fs.streamID("s1") != stream {
		t.Fatal("the resume started a new stream")
	}
	again.mu.Lock()
	want := again.view()
	again.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
}

// A subagent's stream (<root>:agent:<child>) has its own limit, and is
// windowed on its own; its parent's stream is left as it is.
func TestSubagentStreamIsWindowedOnItsOwn(t *testing.T) {
	h := newHarness(t, withWindowBudget(1000))
	h.fs.setMaxBytes(2000)
	const child = "s1:agent:a1"
	root := newFakeSource(session(3, false)...)
	sub := newWindowSource(padded(1, 5)...)
	rs, cs := h.open("s1", root), h.open(child, sub)
	sub.add(padded(6, 30)...)
	if err := cs.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := rs.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	sub.mu.Lock()
	want := sub.view()
	sub.mu.Unlock()
	if want[1].Kind != kindRecords || !strings.Contains(string(want[1].Body), "notice") {
		t.Fatal("the subagent's stream has no window")
	}
	checkStored(t, h.fs, child, want)
	checkStored(t, h.fs, "s1", session(3, false))
}
