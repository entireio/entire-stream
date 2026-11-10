package streamcmd

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// fakeOverlaps answers the heads-up's questions and keeps its state, as
// the stream client does (its state outlives a headsUp, as the file does).
type fakeOverlaps struct {
	mu     sync.Mutex
	answer []livestream.Overlap
	err    error
	asked  int
	at     []time.Time // when each question came
	state  livestream.HeadsUp
	// loadErr fails LoadHeadsUp (an unreadable file) with the state it
	// would have read lost.
	loadErr error
	saves   int
}

func (f *fakeOverlaps) Overlaps(context.Context, string) ([]livestream.Overlap, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked++
	f.at = append(f.at, time.Now())
	return slices.Clone(f.answer), f.err
}

func (f *fakeOverlaps) LoadHeadsUp(string) (livestream.HeadsUp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.loadErr != nil {
		return livestream.HeadsUp{}, f.loadErr
	}
	return livestream.HeadsUp{Seen: slices.Clone(f.state.Seen), Given: slices.Clone(f.state.Given)}, nil
}

func (f *fakeOverlaps) SaveHeadsUp(_ string, h livestream.HeadsUp) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saves++
	f.state = livestream.HeadsUp{Seen: slices.Clone(h.Seen), Given: slices.Clone(h.Given)}
	return nil
}

func (f *fakeOverlaps) set(answer []livestream.Overlap, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer, f.err = answer, err
}

var testNow = time.Date(2026, 11, 9, 12, 0, 0, 0, time.UTC)

func overlap(session, root, login, path string, ago time.Duration, own bool) livestream.Overlap {
	return livestream.Overlap{Path: path, SessionID: session, FamilyRoot: root, Owner: livestream.Owner{ID: "u-" + login, Login: login}, LastEditAt: testNow.Add(-ago), Own: own}
}

// newTestHeadsUp is a heads-up on src at testNow, its reports in lines.
func newTestHeadsUp(src *fakeOverlaps, lines *[]string) *headsUp {
	h := newHeadsUp(src, "s1", func(l string) { *lines = append(*lines, l) }, nil)
	h.now = func() time.Time { return testNow }
	return h
}

func TestHeadsUpTellsEachOverlapOnce(t *testing.T) {
	t.Parallel()
	src := &fakeOverlaps{}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	src.set([]livestream.Overlap{
		overlap("o1", "o1", "bob", "src/a.go", 3*time.Minute, false),
		// o1's subagent edited the same file: the same overlap.
		overlap("o1:agent:x", "o1", "bob", "src/a.go", 2*time.Minute, false),
		overlap("m2", "m2", "me", "b.go", 0, true),
	}, nil)
	h.poll(t.Context())
	h.poll(t.Context())
	want := []string{
		`heads-up: "bob"'s live session also edited "src/a.go" 3 min ago and is still running. (session o1)`,
		`heads-up: your other live session also edited "b.go" 0 min ago and is still running. (session m2)`,
	}
	if !slices.Equal(lines, want) {
		t.Fatalf("status lines:\n%q\nwant\n%q", lines, want)
	}
	text, keys := h.pending()
	if want := notePrefix + `"bob"'s live session also edited "src/a.go" 3 min ago and is still running. your other live session also edited "b.go" 0 min ago and is still running.`; text != want {
		t.Fatalf("note:\n%s\nwant\n%s", text, want)
	}
	h.markGiven(keys)
	if text, _ := h.pending(); text != "" {
		t.Fatalf("given overlaps are given again: %s", text)
	}
	// A later edit of the same pair is not told again; a new path is.
	src.set([]livestream.Overlap{overlap("o1", "o1", "bob", "src/a.go", 0, false), overlap("o1", "o1", "bob", "c.go", 0, false)}, nil)
	h.poll(t.Context())
	if text, _ := h.pending(); !strings.Contains(text, `"c.go"`) || strings.Contains(text, "a.go") {
		t.Fatalf("note after a new path: %s", text)
	}
}

func TestHeadsUpSurvivesARestart(t *testing.T) {
	t.Parallel()
	src := &fakeOverlaps{}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	src.set([]livestream.Overlap{overlap("o1", "o1", "bob", "a.go", time.Minute, false), overlap("o2", "o2", "eve", "b.go", time.Minute, false)}, nil)
	h.poll(t.Context())
	_, keys := h.pending()
	h.markGiven(keys[:1]) // a.go given; b.go only seen
	// A new run on the same state: nothing is told again, and what the
	// agent didn't get yet is still queued.
	var again []string
	h2 := newTestHeadsUp(src, &again)
	h2.poll(t.Context())
	if len(again) != 0 {
		t.Fatalf("told again after a restart: %q", again)
	}
	if text, _ := h2.pending(); !strings.Contains(text, `"b.go"`) || strings.Contains(text, `"a.go"`) {
		t.Fatalf("note after a restart: %s", text)
	}
}

func TestHeadsUpDropsAVanishedSession(t *testing.T) {
	t.Parallel()
	src := &fakeOverlaps{}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	src.set([]livestream.Overlap{overlap("o1", "o1", "bob", "a.go", time.Minute, false), overlap("o2", "o2", "eve", "b.go", time.Minute, false)}, nil)
	h.poll(t.Context())
	// o1 closed or went idle: its note is dropped before the agent gets it.
	src.set([]livestream.Overlap{overlap("o2", "o2", "eve", "b.go", time.Minute, false)}, nil)
	h.poll(t.Context())
	if text, _ := h.pending(); strings.Contains(text, "a.go") || !strings.Contains(text, "b.go") {
		t.Fatalf("note: %s", text)
	}
}

func TestHeadsUpReportsAFailureOnce(t *testing.T) {
	t.Parallel()
	src := &fakeOverlaps{}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	src.set(nil, errors.New("server answered 503: \u202ebad\nline"))
	h.poll(t.Context())
	h.poll(t.Context())
	if len(lines) != 1 || !strings.HasSuffix(lines[0], "cannot ask for overlaps (retrying): server answered 503: badline") {
		t.Fatalf("status lines %q, want the failure once", lines)
	}
	// Until the session's stream started, the server isn't asked.
	h.started = func() bool { return false }
	before := src.asked
	h.poll(t.Context())
	if src.asked != before {
		t.Fatal("asked before the session's stream started")
	}
}

// An unreadable heads-up file is reported once; the heads-up starts with
// nothing told and its first save replaces the file.
func TestHeadsUpReplacesAnUnreadableFile(t *testing.T) {
	t.Parallel()
	src := &fakeOverlaps{loadErr: errors.New("heads-up of session s1: s1.json.heads-up.json is unreadable; it is replaced\u202e")}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	src.loadErr = nil
	src.set([]livestream.Overlap{overlap("o1", "o1", "bob", "a.go", 0, false)}, nil)
	h.poll(t.Context())
	h.poll(t.Context())
	want := []string{
		"heads-up: heads-up of session s1: s1.json.heads-up.json is unreadable; it is replaced",
		`heads-up: "bob"'s live session also edited "a.go" 0 min ago and is still running. (session o1)`,
	}
	if !slices.Equal(lines, want) {
		t.Fatalf("status lines:\n%q\nwant\n%q", lines, want)
	}
	if src.saves != 1 || !slices.Equal(src.state.Seen, []livestream.OverlapKey{{Session: "o1", Path: "a.go"}}) {
		t.Fatalf("saves %d, state %+v: want the file replaced once", src.saves, src.state)
	}
}

// A refusal's message is the server's: shown without what could change how
// the status line reads, as entire-api's paths are checked.
func TestStripDropsWhatMisleads(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"a\u200bb":       "ab",
		"a\U000E0041b":   "ab",
		"a\uFE0Fb":       "ab",
		"a\u00ADb":       "ab",
		"a\u00A0b":       "ab",
		"a\u3000b":       "ab",
		"a\u2028b\u2029": "ab",
		"a\x1b[31mb":     "a[31mb",
		"a\xffb":         "ab",
		"dir/ x é":       "dir/ x é",
	} {
		if got := strip(in); got != want {
			t.Errorf("strip(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNoteIsSanitizedAndBounded(t *testing.T) {
	t.Parallel()
	var items []livestream.Overlap
	items = append(items, overlap("o1", "o1", "bo\"b\n\u202e", "src/a\"b\nc\u2066\u200b.go", 90*time.Second, false))
	items = append(items, overlap("o2", "o2", "", strings.Repeat("é", 100), 0, false))
	for i := range 6 {
		items = append(items, overlap("o"+string(rune('3'+i)), "", "eve", "p.go", 0, false))
	}
	got := note(items, testNow)
	if !strings.HasPrefix(got, notePrefix+`"bo\"b"'s live session also edited "src/a\"bc.go" 1 min ago and is still running. another live session also edited "`) {
		t.Fatalf("note: %s", got)
	}
	if strings.ContainsAny(got, "\n\r\u202e\u2066\u200b\u2028") || !strings.HasSuffix(got, " (and 3 more)") {
		t.Fatalf("note: %s", got)
	}
	if long := `"` + strings.Repeat("é", 60) + `"`; !strings.Contains(got, long) || strings.Contains(got, strings.Repeat("é", 61)) {
		t.Fatalf("a value is not cut to %d bytes: %s", maxNoteValue, got)
	}
	if note(nil, testNow) != "" {
		t.Fatal("a note without overlaps")
	}
}

func TestDesktopShowsAtMostOneAMinute(t *testing.T) {
	t.Parallel()
	now := testNow
	var shown [][]string
	d := &desktop{goos: "linux", now: func() time.Time { return now }, report: func(string) {},
		run: func(_ context.Context, name string, args ...string) error {
			shown = append(shown, append([]string{name}, args...))
			return nil
		}}
	d.show("first")
	d.show("second")
	d.show("third")
	d.flush()
	if len(shown) != 1 {
		t.Fatalf("shown %q, want one", shown)
	}
	now = now.Add(notifyEvery)
	d.flush()
	if len(shown) != 2 || shown[1][len(shown[1])-1] != "second (and 1 more)" {
		t.Fatalf("shown %q, want the waiting lines in one", shown)
	}
}

func TestNotifierGetsTheTextAsArguments(t *testing.T) {
	t.Parallel()
	body := `"x" end tell; do shell script "rm -rf ~"`
	name, args, ok := notifyCommand("darwin", notifyTitle, body)
	if !ok || name != "osascript" || args[len(args)-1] != body || args[len(args)-2] != notifyTitle {
		t.Fatalf("darwin: %s %q", name, args)
	}
	for _, a := range args[:len(args)-2] {
		if strings.Contains(a, body) || strings.Contains(a, notifyTitle) {
			t.Fatalf("the text is in the script: %q", a)
		}
	}
	if name, args, ok := notifyCommand("linux", notifyTitle, body+" <b>&"); !ok || name != "notify-send" || !slices.Equal(args[len(args)-3:], []string{"--", notifyTitle, body + " &lt;b&gt;&amp;"}) {
		t.Fatalf("linux: %s %q", name, args)
	}
	if _, _, ok := notifyCommand("windows", notifyTitle, body); ok {
		t.Fatal("a notifier on windows")
	}
}

// run asks at once, then every headsUpEvery, and soon after an edit; a
// burst of edits can't postpone the question past twice headsUpAfterEdit.
func TestHeadsUpAsksAgainAfterAnEdit(t *testing.T) {
	before, beforeEdit := headsUpEvery, headsUpAfterEdit
	headsUpEvery, headsUpAfterEdit = time.Hour, 100*time.Millisecond
	t.Cleanup(func() { headsUpEvery, headsUpAfterEdit = before, beforeEdit })
	src := &fakeOverlaps{}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	edited := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); h.run(ctx, edited) }()
	asked := func() int { src.mu.Lock(); defer src.mu.Unlock(); return src.asked }
	waitFor(t, "the first question", func() bool { return asked() == 1 })
	burst, stopBurst := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(burst)
		for {
			select {
			case <-stopBurst:
				return
			case edited <- struct{}{}:
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	start := time.Now()
	waitFor(t, "a question during a burst of edits", func() bool { return asked() == 2 })
	took := time.Since(start)
	close(stopBurst)
	<-burst
	cancel()
	<-done
	if took > 5*headsUpAfterEdit {
		t.Fatalf("the question came %v into the burst, want about %v", took, headsUpAfterEdit)
	}
}

// Signals coalesce: the edits of one transcript line (a signal per
// files.edited event) get one question, headsUpAfterEdit after the latest.
func TestHeadsUpAsksOnceAfterTheLatestSignal(t *testing.T) {
	before, beforeEdit := headsUpEvery, headsUpAfterEdit
	headsUpEvery, headsUpAfterEdit = time.Hour, 200*time.Millisecond
	t.Cleanup(func() { headsUpEvery, headsUpAfterEdit = before, beforeEdit })
	src := &fakeOverlaps{}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	edited := make(chan struct{}) // a send returns once run has it
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); h.run(ctx, edited) }()
	t.Cleanup(func() { cancel(); <-done })
	asked := func() int { src.mu.Lock(); defer src.mu.Unlock(); return src.asked }
	waitFor(t, "the first question", func() bool { return asked() == 1 })
	edited <- struct{}{}
	time.Sleep(headsUpAfterEdit / 2)
	latest := time.Now()
	for range 3 { // a 250-path line: three files.edited events
		edited <- struct{}{}
	}
	waitFor(t, "a question after the edits", func() bool { return asked() == 2 })
	time.Sleep(3 * headsUpAfterEdit)
	src.mu.Lock()
	defer src.mu.Unlock()
	if src.asked != 2 {
		t.Fatalf("asked %d times, want once after the signals", src.asked-1)
	}
	if after := src.at[1].Sub(latest); after < headsUpAfterEdit {
		t.Fatalf("asked %v after the latest signal, want %v", after, headsUpAfterEdit)
	}
}

func TestNewDesktopIsThisSystems(t *testing.T) {
	t.Parallel()
	d := newDesktop(func(string) {})
	if want := runtime.GOOS == "darwin" || runtime.GOOS == "linux"; (d != nil) != want {
		t.Fatalf("newDesktop on %s = %v", runtime.GOOS, d)
	}
}
