package livestream_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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
	fails   int     // Window calls left that fail with ErrSourceChanged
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
	if w.fails > 0 {
		w.fails--
		w.next = -1 // positioned nowhere: the caller must ResetTo
		return 0, fmt.Errorf("window source: rewritten while choosing: %w", livestream.ErrSourceChanged)
	}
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
	if w.next < 0 {
		return livestream.Event{}, false, errors.New("window source: read before ResetTo after a failed Window")
	}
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

// A windowed stream refused soon after its history (grown by less than a
// quarter of its budget) is taken for a window that didn't fit: it is
// halved, not made again at the full budget on every batch.
func TestRefusalSoonAfterTheWindowHalvesIt(t *testing.T) {
	h := newHarness(t, withWindowBudget(1000))
	h.fs.setMaxBytes(1050) // the window fits, with less than a quarter more
	src := newWindowSource(padded(1, 40)...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		src.add(padded(41+2*i, 2)...)
		if err := s.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	budgets, _ := src.asked()
	if want := []int64{1000, 500}; !slices.Equal(budgets, want) {
		t.Fatalf("window budgets %v, want %v", budgets, want)
	}
	src.mu.Lock()
	want := src.view()
	src.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
}

// Size restarts back to back (halvings) wait the retry backoff between
// them, as other refusals do.
func TestHalvingsBackOff(t *testing.T) {
	const minBackoff = 100 * time.Millisecond
	h := newHarness(t, withWindowBudget(1600), func(c *livestream.Config) {
		c.MinBackoff, c.MaxBackoff = minBackoff, 2*minBackoff
	})
	h.fs.setMaxBytes(500)
	src := newWindowSource(padded(1, 40)...)
	began := time.Now()
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if budgets, _ := src.asked(); len(budgets) != 3 {
		t.Fatalf("window budgets %v, want two halvings", budgets)
	}
	if took := time.Since(began); took < 2*minBackoff {
		t.Fatalf("two halvings took %v, want at least two backoffs (%v)", took, 2*minBackoff)
	}
}

// A session refused whole each time, its history within every budget (the
// server counts what the client doesn't: other limits), is said to be
// refused whole: each restart reports it starts a whole stream again, and
// the stop names no window it never had.
func TestTooLargeWithoutAWindowSaysSo(t *testing.T) {
	h := newHarness(t, withWindowBudget(1<<20))
	h.fs.setMaxBytes(60)
	src := newWindowSource(padded(1, 3)...)
	s := h.open("s1", src)
	err := waitDone(t, s)
	if se := serverError(err); se == nil || se.Code != codeTooLarge {
		t.Fatalf("stream error %v, want the session_too_large refusal", err)
	}
	if strings.Contains(err.Error(), "latest") || !strings.Contains(err.Error(), "whole") {
		t.Errorf("error %q, want it to say the whole session was refused, no window", err)
	}
	if !h.reported("starting a new stream with the whole session") {
		t.Errorf("reports %q, want each restart without a window reported", h.reports)
	}
}

// A window that can't be chosen for a change to the source while it reads
// (ErrSourceChanged) is tried again later from the old stream, at the same
// budget: it is no halving.
func TestWindowFailureIsRetriedNotHalved(t *testing.T) {
	h := newHarness(t, withWindowBudget(1000))
	h.fs.setMaxBytes(2000)
	src := newWindowSource(padded(1, 40)...)
	src.fails = 1
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	budgets, _ := src.asked()
	if want := []int64{1000, 1000}; !slices.Equal(budgets, want) {
		t.Fatalf("window budgets %v, want %v: the same budget again", budgets, want)
	}
	src.mu.Lock()
	want := src.view()
	src.mu.Unlock()
	checkStored(t, h.fs, "s1", want)
}

// A session given up for size is remembered: the next run sends its saved
// stream once and stops again, without halving down from the full budget
// once more; once the session has grown, a run tries a full window again.
func TestGiveUpForSizeIsRemembered(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir), withWindowBudget(1600))
	h.fs.setMaxBytes(60)
	src := newWindowSource(padded(1, 40)...)
	if err := waitDone(t, h.open("s1", src)); serverError(err) == nil {
		t.Fatalf("first run: %v, want the session_too_large stop", err)
	} else if !strings.Contains(err.Error(), "the next run tries again once the session has grown") {
		t.Errorf("error %q, want it to say what the next run does", err)
	}

	h.restart()
	again := newWindowSource(padded(1, 40)...)
	if err := waitDone(t, h.open("s1", again)); serverError(err) == nil {
		t.Fatalf("second run: %v, want the session_too_large stop", err)
	}
	if budgets, _ := again.asked(); len(budgets) != 0 {
		t.Fatalf("second run's window budgets %v, want none: it gave up, and the session didn't grow", budgets)
	}

	h.restart()
	grown := newWindowSource(padded(1, 45)...)
	if err := waitDone(t, h.open("s1", grown)); serverError(err) == nil {
		t.Fatalf("third run: %v, want the session_too_large stop after its halvings", err)
	}
	if budgets, _ := grown.asked(); len(budgets) == 0 || budgets[0] != 1600 {
		t.Fatalf("third run's window budgets %v, want a full window first: the session grew", budgets)
	}
}

// sizeStep is one step of TestSizeStateMachine: what happens to the
// session, and what the client then does.
type sizeStep struct {
	name    string
	limit   int  // the server's session limit from this step on (0: none)
	grow    int  // records the session grows by
	restart bool // a new run (client and source) resumes the saved stream
	budgets []int64
	stops   bool  // the stream stops for size
	window  bool  // the saved stream is windowed
	budget  int64 // its saved budget
}

// The size refusals' state machine, one session through every transition:
// a whole stream; a refusal windows it at the full budget; a refusal soon
// after halves it; growth past a quarter of the budget earns a full window
// again; refusals halve it down to an eighth, then it gives up, saving
// where the session ended; the next run gives up at once, without
// windowing again; a run after the session grew tries a full window; a run
// the server takes resumes the windowed stream. At each step the server
// holds the current stream's events once each, in order, and the saved
// stream says whether it is windowed, with a format a build without
// windows can't resume (savedFormat).
func TestSizeStateMachine(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir), withWindowBudget(1600))
	steps := []sizeStep{
		{name: "whole under the limit", limit: 3000, grow: 5, restart: true},
		{name: "refusal: a window at the full budget", limit: 3000, grow: 30, budgets: []int64{1600}, window: true, budget: 1600},
		{name: "refusal soon after: halved", limit: 1650, grow: 2, budgets: []int64{800}, window: true, budget: 800},
		{name: "refusal after growth: a full window again", limit: 1650, grow: 10, budgets: []int64{1600}, window: true, budget: 1600},
		{name: "refusals: halved to an eighth, then given up", limit: 60, grow: 1, budgets: []int64{800, 400, 200}, stops: true, window: true, budget: 200},
		{name: "next run: given up at once", limit: 60, restart: true, stops: true, window: true, budget: 200},
		{name: "next run after growth: a full window first", limit: 60, grow: 1, restart: true, budgets: []int64{1600, 800, 400, 200}, stops: true, window: true, budget: 200},
		{name: "next run the server takes: resumed", restart: true, window: true, budget: 200},
	}
	var src *windowSource
	var s *livestream.Stream
	n := 0 // the session's records
	for _, st := range steps {
		h.fs.setMaxBytes(st.limit)
		asked := 0
		if st.restart {
			h.restart()
			n += st.grow
			src = newWindowSource(padded(1, n)...)
			s = h.open("s1", src)
		} else {
			asked = len(src.budgets)
			src.add(padded(n+1, st.grow)...)
			n += st.grow
		}
		if st.stops {
			err := waitDone(t, s)
			if se := serverError(err); se == nil || se.Code != codeTooLarge {
				t.Fatalf("%s: stream error %v, want the session_too_large stop", st.name, err)
			}
		} else if err := s.Flush(t.Context()); err != nil {
			t.Fatalf("%s: Flush: %v", st.name, err)
		}
		budgets, _ := src.asked()
		if got := budgets[asked:]; !slices.Equal(got, st.budgets) {
			t.Fatalf("%s: window budgets %v, want %v", st.name, got, st.budgets)
		}
		src.mu.Lock()
		start, view := src.start, src.view()
		src.mu.Unlock()
		if !st.stops {
			checkStored(t, h.fs, "s1", view)
		}
		saved := readState(t, dir)["s1"]
		if (saved.Window > 0) != st.window || saved.Window != int64(start) || saved.Budget != st.budget {
			t.Fatalf("%s: saved window %d, budget %d; want windowed %v (at %d), budget %d", st.name, saved.Window, saved.Budget, st.window, start, st.budget)
		}
		wantFormat := src.Format()
		if st.window {
			wantFormat += " +window"
		}
		if saved.Format != wantFormat {
			t.Fatalf("%s: saved format %q, want %q", st.name, saved.Format, wantFormat)
		}
		if st.stops && saved.SizeEnd == 0 {
			t.Fatalf("%s: a stream given up for size saved no sizeEnd", st.name)
		}
		if !st.stops && !st.restart && saved.SizeEnd != 0 {
			t.Fatalf("%s: saved sizeEnd %d on a stream that didn't give up", st.name, saved.SizeEnd)
		}
	}
}
