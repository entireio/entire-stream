package sessionsource

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// Agents that rewrite their transcript in place: Droid rewrites line 1 (its
// session_start header) when the title changes, Cursor drops a trailing
// turn_ended line and writes the next message in its place.

func droidHeader(title string) string {
	return `{"type":"session_start","id":"s1","title":"` + title + `"}` + "\n"
}

// roleUser is the role of a user message.
const roleUser = "user"

func droidMessage(n int, role, text string) string {
	content := `"` + text + `"`
	if role == transcript.TypeAssistant {
		content = `[{"type":"text","text":"` + text + `"}]`
	}
	return fmt.Sprintf(`{"type":"message","id":"m%d","timestamp":"2026-01-01T00:00:%02dZ","message":{"role":%q,"content":%s}}`+"\n", n, n, role, content)
}

func droidTranscript(path string) Transcript {
	tr := fileTranscript(path)
	tr.Agent, tr.NewAdapter = "Factory Droid", func() Adapter { return transcript.NewDroidAdapter() }
	tr.RewritesInPlace = true
	return tr
}

func cursorTranscript(path string) Transcript {
	tr := droidTranscript(path)
	tr.Agent, tr.NewAdapter = "Cursor", func() Adapter { return transcript.NewCursorAdapter() }
	return tr
}

// rewriteInPlace truncates and rewrites the file at path, keeping its inode.
func rewriteInPlace(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

// fresh is every event of the transcript at path, read from line 1.
func fresh(t *testing.T, tr Transcript) []livestream.Event {
	t.Helper()
	return drain(t, newTestSource(t, tr))
}

func TestDroidHeaderRewriteCarriesOn(t *testing.T) {
	body := droidMessage(1, roleUser, "hello") + droidMessage(2, transcript.TypeAssistant, "hi")
	for name, title := range map[string]string{
		"longer":  "a much longer title, set after the first edit",
		"shorter": "t",
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, []byte(droidHeader("first prompt")+body))
			tr := droidTranscript(path)
			s := newTestSource(t, tr)
			got := drain(t, s)

			rewriteInPlace(t, path, droidHeader(title)+body)
			got = append(got, drain(t, s)...)
			appendFile(t, path, []byte(droidMessage(3, roleUser, "next")))
			got = append(got, drain(t, s)...)

			requireSameEvents(t, got, fresh(t, tr))
			if len(got) != 4 {
				t.Fatalf("got %d events, want session.open and 3 records", len(got))
			}
		})
	}
}

func TestDroidRenamedRewriteCarriesOn(t *testing.T) {
	data := droidHeader("first prompt") + droidMessage(1, roleUser, "hello")
	path := writeTemp(t, []byte(data))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)
	got := drain(t, s)

	// A temporary file renamed over it: a new inode, the same content plus a line.
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(droidHeader("renamed")+droidMessage(1, roleUser, "hello")+droidMessage(2, transcript.TypeAssistant, "hi")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, tr))
	if len(got) != 3 {
		t.Fatalf("got %d events, want session.open and 2 records", len(got))
	}
}

func TestCursorTurnEndedReplacedCarriesOn(t *testing.T) {
	user := func(text string) string {
		return `{"role":"user","message":{"content":[{"type":"text","text":"<user_query>` + text + `</user_query>"}]}}` + "\n"
	}
	assistant := `{"role":"assistant","message":{"content":[{"type":"text","text":"Hello"}]}}` + "\n"
	turnEnded := `{"type":"turn_ended"}` + "\n"

	path := writeTemp(t, []byte(user("hi")+assistant))
	tr := cursorTranscript(path)
	s := newTestSource(t, tr)
	got := drain(t, s)
	appendFile(t, path, []byte(turnEnded))
	if more := drain(t, s); len(more) != 0 {
		t.Fatalf("turn_ended gave %d events, want none (the test needs a line without records)", len(more))
	}

	// The next turn's first write drops turn_ended and puts the message there.
	rewriteInPlace(t, path, user("hi")+assistant+user("again"))
	got = append(got, drain(t, s)...)
	appendFile(t, path, []byte(assistant))
	got = append(got, drain(t, s)...)

	requireSameEvents(t, got, fresh(t, tr))
	if last := decodeRecords(t, got[len(got)-2]); !strings.Contains(string(last[0].Content), "again") {
		t.Fatalf("the message written over turn_ended is missing: %s", got[len(got)-2].Body)
	}
}

// An unfinished last line waits until a line follows it or the session ended,
// so its rewrite is unseen; a resume up to it still finds it.
func TestUnfinishedLastLineWaits(t *testing.T) {
	line := func(text string) string {
		return `{"role":"assistant","message":{"content":[{"type":"text","text":"` + text + `"}]}}` + "\n"
	}
	path := writeTemp(t, []byte(line("one")+line("open")))
	tr := cursorTranscript(path)
	tr.Unfinished = func(l []byte) bool { return bytes.Contains(l, []byte("open")) }
	s := newTestSource(t, tr)
	got := drain(t, s)
	if len(got) != 2 {
		t.Fatalf("got %d events, want session.open and the finished line", len(got))
	}
	replaceFile(t, path, []byte(line("one")+line("open, then more")))
	if more := drain(t, s); len(more) != 0 {
		t.Fatalf("the rewritten line gave %d events while still the last", len(more))
	}
	appendFile(t, path, []byte(line("two")+line("open again")))
	got = append(got, drain(t, s)...)
	if len(got) != 4 {
		t.Fatalf("got %d events, want the followed line and the next", len(got))
	}
	s.Ended()
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got[:len(got)-1], fresh(t, cursorTranscript(path)))

	// Rewritten in place, then ended before another read: the line as it is now.
	last := newTestSource(t, tr)
	got = drain(t, last)
	rewriteInPlace(t, path, line("one")+line("open, then more")+line("two")+line("open at the end"))
	last.Ended()
	got = append(got, drain(t, last)...)
	requireSameEvents(t, got[:len(got)-1], fresh(t, cursorTranscript(path)))

	resumed := newTestSource(t, tr)
	if err := resumed.ResetTo(6); err != nil {
		t.Fatalf("resuming after the last line, which was sent at the end: %v", err)
	}
}

func TestRewriteThatChangesEventsIsANewStream(t *testing.T) {
	header := droidHeader("first prompt")
	path := writeTemp(t, []byte(header+droidMessage(1, roleUser, "hello")+droidMessage(2, transcript.TypeAssistant, "hi")))
	s := newTestSource(t, droidTranscript(path))
	drain(t, s)

	// Compaction or a rewind: a line that gave an event is different.
	rewriteInPlace(t, path, header+droidMessage(1, roleUser, "hello")+droidMessage(2, transcript.TypeAssistant, "a summary")+droidMessage(3, roleUser, "next"))
	if _, _, err := s.Next(); !shrunk(err) {
		t.Fatalf("Next on a transcript with other history: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", err)
	}
}

func TestRewriteCaughtHalfWrittenWaits(t *testing.T) {
	header := droidHeader("first prompt")
	body := droidMessage(1, roleUser, "hello") + droidMessage(2, transcript.TypeAssistant, "hi")
	final := droidHeader("a longer title") + body + droidMessage(3, roleUser, "next")
	for name, partial := range map[string]string{
		"empty": "",
		"short": droidHeader("a longer title") + droidMessage(1, roleUser, "hello"),
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, []byte(header+body))
			tr := droidTranscript(path)
			s := newTestSource(t, tr)
			got := drain(t, s)

			rewriteInPlace(t, path, partial)
			if e, ok, err := s.Next(); ok || err != nil {
				t.Fatalf("Next on a half-written rewrite: %v %v %v, want nothing yet", e.Kind, ok, err)
			}
			rewriteInPlace(t, path, final)
			got = append(got, drain(t, s)...)
			requireSameEvents(t, got, fresh(t, tr))
		})
	}

	t.Run("still short after the wait", func(t *testing.T) {
		path := writeTemp(t, []byte(header+body))
		s := newTestSource(t, droidTranscript(path))
		s.wait = 50 * time.Millisecond
		drain(t, s)
		rewriteInPlace(t, path, header)
		if e, ok, err := s.Next(); ok || err != nil {
			t.Fatalf("Next on a half-written rewrite: %v %v %v, want nothing yet", e.Kind, ok, err)
		}
		// The source wakes itself once the wait is over, with no change.
		select {
		case <-s.Ready():
		case <-time.After(5 * time.Second):
			t.Fatal("no wake after the rewrite wait")
		}
		if _, _, err := s.Next(); !shrunk(err) {
			t.Fatalf("Next after the wait: %v, want ErrTranscriptShrunk (and livestream.ErrSourceChanged)", err)
		}
	})
}

// countingAdapter counts the bytes fed to the adapters it wraps.
type countingAdapter struct {
	Adapter

	fed *int
}

func (a countingAdapter) Feed(chunk []byte) []transcript.Record {
	*a.fed += len(chunk)
	return a.Adapter.Feed(chunk)
}

// TestHalfWrittenRewriteIsNotRereadUnchanged: while a rewrite caught half
// written waits for the rest, wakes that find the file as the last try left
// it don't reread it from line 1.
func TestHalfWrittenRewriteIsNotRereadUnchanged(t *testing.T) {
	header := droidHeader("first prompt")
	body := droidMessage(1, roleUser, "hello") + droidMessage(2, transcript.TypeAssistant, "hi")
	path := writeTemp(t, []byte(header+body))
	tr := droidTranscript(path)
	fed := 0
	tr.NewAdapter = func() Adapter { return countingAdapter{transcript.NewDroidAdapter(), &fed} }
	s := newTestSource(t, tr)
	got := drain(t, s)

	rewriteInPlace(t, path, droidHeader("a longer title")+droidMessage(1, roleUser, "hello"))
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("Next on a half-written rewrite: %v %v %v, want nothing yet", e.Kind, ok, err)
	}
	before := fed
	for range 3 {
		if e, ok, err := s.Next(); ok || err != nil {
			t.Fatalf("Next with the file unchanged: %v %v %v, want nothing yet", e.Kind, ok, err)
		}
	}
	if fed != before {
		t.Fatalf("wakes with the file unchanged reread %d bytes, want none", fed-before)
	}

	rewriteInPlace(t, path, droidHeader("a longer title")+body+droidMessage(3, roleUser, "next"))
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, droidTranscript(path)))
}

// TestRewriteReplayRebuildsLineState replaces the transcript (same content)
// at every producing line of a fixture with subagents: the spawn state
// rebuilt by the replay gives exactly a straight read.
func TestRewriteReplayRebuildsLineState(t *testing.T) {
	data := readFixture(t, subagentFixture)
	tr := subagentTranscript(subagentFixture, testNaming(nil))
	tr.RewritesInPlace = true
	want := fresh(t, tr)

	for _, cut := range producingLines(data) {
		path := writeTemp(t, data[:cut])
		live := tr
		live.Open = func() (*os.File, error) { return openShared(path) }
		s := newTestSource(t, live)
		got := drain(t, s)
		replaceFile(t, path, data)
		got = append(got, drain(t, s)...)
		requireSameEvents(t, got, want)
	}
}

func replaceFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := filepath.Join(filepath.Dir(path), "replacement.jsonl")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// TestAppendsAreNotRewrites streams Claude transcripts appended line by
// line, with and without RewritesInPlace: never a replay, and the same events
// as a straight read.
func TestAppendsAreNotRewrites(t *testing.T) {
	for _, fixture := range fixtures {
		for _, rewrites := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s rewrites=%v", filepath.Base(fixture), rewrites), func(t *testing.T) {
				data := readFixture(t, fixture)
				path := writeTemp(t, nil)
				tr := fileTranscript(path)
				tr.RewritesInPlace = rewrites
				s := newTestSource(t, tr)
				var got []livestream.Event
				for line := range bytes.Lines(data) {
					appendFile(t, path, line)
					got = append(got, drain(t, s)...)
					if s.rewrite != nil {
						t.Fatal("an append was taken for a rewrite")
					}
				}
				requireSameEvents(t, got, fresh(t, fileTranscript(fixture)))
			})
		}
	}
}

// TestRewritesInPlaceIsOptIn: without RewritesInPlace a transcript is
// append-only, as before rewrites were replayed: a truncation or a
// replacement, even an equal one, and a rewrite that leaves it shorter are
// ErrTranscriptShrunk at once, with no replay and no wait.
func TestRewritesInPlaceIsOptIn(t *testing.T) {
	data := readFixture(t, fixtures[0])
	cases := map[string]func(path string){
		"truncated": func(path string) {
			if err := os.Truncate(path, int64(len(data)/2)); err != nil {
				t.Fatal(err)
			}
		},
		"replaced by an equal one": func(path string) { replaceFile(t, path, data) },
		"rewritten shorter":        func(path string) { rewriteInPlace(t, path, string(data[1:])) },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, data)
			s := newTestSource(t, fileTranscript(path))
			drain(t, s)
			change(path)
			if _, _, err := s.Next(); !shrunk(err) {
				t.Fatalf("Next: %v, want ErrTranscriptShrunk at once", err)
			}
			if s.rewrite != nil {
				t.Fatal("a rewrite is pending without RewritesInPlace")
			}
		})
	}
}

// TestShrunkRewritableTranscript is TestShrunkTranscriptIsDetected with
// RewritesInPlace: an equal replacement carries on, a truncation is a shrink
// once the wait is over.
func TestShrunkRewritableTranscript(t *testing.T) {
	data := readFixture(t, fixtures[0])
	rewritable := func(path string) Transcript {
		tr := fileTranscript(path)
		tr.RewritesInPlace = true
		return tr
	}
	t.Run("truncated while reading", func(t *testing.T) {
		path := writeTemp(t, data)
		s := newTestSource(t, rewritable(path))
		s.wait = 0 // no wait for the rest of a rewrite
		drain(t, s)
		if err := os.Truncate(path, int64(len(data)/2)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Next(); !shrunk(err) {
			t.Fatalf("Next on a truncated transcript: %v, want ErrTranscriptShrunk", err)
		}
	})
	t.Run("replaced by an equal one while reading", func(t *testing.T) {
		path := writeTemp(t, data)
		s := newTestSource(t, rewritable(path))
		n := int64(len(drain(t, s)))
		replaceFile(t, path, data)
		if e, ok, err := s.Next(); ok || err != nil {
			t.Fatalf("Next on an equal replacement: %v %v %v, want nothing yet", e.Kind, ok, err)
		}
		if err := s.ResetTo(n); err != nil {
			t.Fatalf("ResetTo(%d) on an equal replacement: %v", n, err)
		}
	})
}

// TestRewritesRaceWithReads rewrites line 1 and appends, as Droid does,
// while the client reads; the race detector checks it, and the stream ends
// with the events of a straight read of the final file.
func TestRewritesRaceWithReads(t *testing.T) {
	path := writeTemp(t, []byte(droidHeader("start")))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)

	var wg sync.WaitGroup
	wg.Go(func() {
		var body strings.Builder
		for i := 1; i <= 40; i++ {
			body.WriteString(droidMessage(i, roleUser, "line"))
			// Truncate and rewrite, with a header of another length each time.
			data := droidHeader(strings.Repeat("t", i%7)) + body.String()
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Error(err)
				break
			}
			s.Changed()
		}
		s.Ended()
	})
	var got []livestream.Event
	timeout := time.After(20 * time.Second)
	for len(got) == 0 || got[len(got)-1].Kind != kindClose {
		select {
		case <-s.Ready():
		case <-timeout:
			t.Fatalf("no session.close after %d events", len(got))
		}
		for {
			e, ok, err := s.Next()
			if err != nil {
				t.Fatalf("Next after %d events: %v", len(got), err)
			}
			if !ok {
				break
			}
			got = append(got, e)
		}
	}
	wg.Wait()
	requireSameEvents(t, got[:len(got)-1], fresh(t, tr))
}

// TestRewriteShiftInsideRepeatingPartialLine grows the header while the last
// read ends inside a partial line of repeating bytes: the last bytes read
// still match at their offset, the window before the last line boundary
// doesn't.
func TestRewriteShiftInsideRepeatingPartialLine(t *testing.T) {
	m1 := droidMessage(1, roleUser, "hello")
	partial := `{"type":"message","id":"m2","timestamp":"2026-01-01T00:00:02Z","message":{"role":"user","content":"x` + strings.Repeat(" ", 3000)
	path := writeTemp(t, []byte(droidHeader("ab")+m1+partial))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)
	got := drain(t, s)
	rewriteInPlace(t, path, droidHeader("ab12345")+m1+partial+`y"}}`+"\n")
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, tr))
}

// TestRewriteShiftInsideSkippedLine changes an earlier message while the last
// read ends inside a line over maxLine, whose bytes are skipped as read: the
// window before the last line boundary still sees the shift, so the changed
// events end the stream instead of going unnoticed.
func TestRewriteShiftInsideSkippedLine(t *testing.T) {
	partial := `{"type":"message","id":"m2","timestamp":"2026-01-01T00:00:02Z","message":{"role":"user","content":"x` + strings.Repeat(" ", 3000)
	path := writeTemp(t, []byte(droidHeader("t")+droidMessage(1, roleUser, "hello")+partial))
	s := newTestSource(t, droidTranscript(path))
	s.maxLine = 1000
	drain(t, s)
	rewriteInPlace(t, path, droidHeader("t")+droidMessage(1, roleUser, "hello again")+partial+`y"}}`+"\n")
	if _, _, err := s.Next(); !shrunk(err) {
		t.Fatalf("Next after the rewrite: %v, want ErrTranscriptShrunk", err)
	}
}

// TestRewriteCompensatingLengthsInTheTail changes two lengths that cancel
// out, within the last 1 KiB read.
func TestRewriteCompensatingLengthsInTheTail(t *testing.T) {
	m2 := droidMessage(2, transcript.TypeAssistant, "hi")
	path := writeTemp(t, []byte(droidHeader("ab")+droidMessage(1, roleUser, "hello")+m2))
	s := newTestSource(t, droidTranscript(path))
	drain(t, s)
	rewriteInPlace(t, path, droidHeader("abXX")+droidMessage(1, roleUser, "hel")+m2)
	if _, _, err := s.Next(); !shrunk(err) {
		t.Fatalf("Next after line 2 changed: %v, want ErrTranscriptShrunk", err)
	}
}

// TestRewriteShiftByTheLastLineLength grows the header by exactly the last
// line's length, so the byte before the old offset is still a newline: one
// byte of tail would not see it.
func TestRewriteShiftByTheLastLineLength(t *testing.T) {
	m2 := droidMessage(2, transcript.TypeAssistant, "hi")
	body := droidMessage(1, roleUser, "hello") + m2
	path := writeTemp(t, []byte(droidHeader("ab")+body))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)
	got := drain(t, s)
	rewriteInPlace(t, path, droidHeader("ab"+strings.Repeat("x", len(m2)))+body+droidMessage(3, roleUser, "next"))
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, tr))
}

// TestRewriteHalfWrittenAfterEnded: session.close produced by a replay of a
// half-written file is not yet a different history; the full file then
// gives every event and session.close last.
func TestRewriteHalfWrittenAfterEnded(t *testing.T) {
	body := droidMessage(1, roleUser, "hello") + droidMessage(2, transcript.TypeAssistant, "hi")
	path := writeTemp(t, []byte(droidHeader("first prompt")+body))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)
	got := drain(t, s)
	rewriteInPlace(t, path, droidHeader("a longer title")+droidMessage(1, roleUser, "hello"))
	s.Ended()
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("Next on a half-written rewrite after Ended: %v %v %v, want nothing yet", e.Kind, ok, err)
	}
	rewriteInPlace(t, path, droidHeader("a longer title")+body)
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got[:len(got)-1], fresh(t, tr))
	if got[len(got)-1].Kind != kindClose {
		t.Fatalf("last event %s, want session.close", got[len(got)-1].Kind)
	}
}

// hookedTranscript calls hook before each Open of the transcript at path.
func hookedTranscript(path string, hook func()) Transcript {
	tr := droidTranscript(path)
	tr.Open = func() (*os.File, error) {
		hook()
		return openShared(path)
	}
	return tr
}

// TestRewriteDuringReplayWaits replaces the file while a replay reads a
// half-written one: that is not yet a shrink either.
func TestRewriteDuringReplayWaits(t *testing.T) {
	body := droidMessage(1, roleUser, "hello") + droidMessage(2, transcript.TypeAssistant, "hi")
	full := []byte(droidHeader("a longer title") + body)
	path := writeTemp(t, []byte(droidHeader("first prompt")+body))
	armed := false
	tr := droidTranscript(path)
	tr.Open = func() (*os.File, error) {
		if !armed {
			return openShared(path)
		}
		// The replay gets the half-written file, which the full one replaces
		// once it is open. Windows refuses a rename over an open file, so
		// the replay reads the half-written one as moved aside, as POSIX
		// keeps it for a reader.
		armed = false
		half := filepath.Join(filepath.Dir(path), "half-written.jsonl")
		if err := os.Rename(path, half); err != nil {
			t.Fatal(err)
		}
		replaceFile(t, path, full)
		return openShared(half)
	}
	s := newTestSource(t, tr)
	got := drain(t, s)
	rewriteInPlace(t, path, droidHeader("a longer title")+droidMessage(1, roleUser, "hello"))
	armed = true
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("Next with a rewrite during the replay: %v %v %v, want nothing yet", e.Kind, ok, err)
	}
	if armed {
		t.Fatal("the replay did not open the transcript")
	}
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, droidTranscript(path)))
}

// TestReplacedAtEveryWakeIsReplayed: a transcript replaced (renamed over)
// before every open is seen at the next wake, when the source reopens it,
// and replayed each time: never a shrink, nothing produced twice, and
// reading settles once the file stays. Nothing opens the path between
// reads, so a rename is seen at the next wake, not within the Next that
// read the file.
func TestReplacedAtEveryWakeIsReplayed(t *testing.T) {
	data := []byte(droidHeader("t") + droidMessage(1, roleUser, "hello"))
	path := writeTemp(t, data)
	armed := false
	tr := hookedTranscript(path, func() {
		if armed {
			replaceFile(t, path, data)
		}
	})
	s := newTestSource(t, tr)
	s.wait = time.Hour
	got := drain(t, s)
	armed = true
	for range 5 {
		if e, ok, err := s.Next(); ok || err != nil {
			t.Fatalf("Next on a replaced transcript: %v %v %v, want nothing new", e.Kind, ok, err)
		}
	}
	armed = false
	appendFile(t, path, []byte(droidMessage(2, transcript.TypeAssistant, "hi")))
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, droidTranscript(path)))
}

// TestResetToDropsAPendingRewrite: a reset (the client's new stream) forgets
// a rewrite waiting for the rest of the file.
func TestResetToDropsAPendingRewrite(t *testing.T) {
	header := droidHeader("first prompt")
	path := writeTemp(t, []byte(header+droidMessage(1, roleUser, "hello")+droidMessage(2, transcript.TypeAssistant, "hi")))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)
	drain(t, s)
	rewriteInPlace(t, path, "")
	if e, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("Next on a half-written rewrite: %v %v %v, want nothing yet", e.Kind, ok, err)
	}
	rewriteInPlace(t, path, header+droidMessage(1, roleUser, "hello")+droidMessage(2, transcript.TypeAssistant, "other"))
	if err := s.ResetTo(1); err != nil {
		t.Fatal(err)
	}
	requireSameEvents(t, drain(t, s), fresh(t, tr))
}

// TestRewriteOfThePartialLine rewrites only the line still being written:
// the bytes before its start are unchanged, the last ones read are not.
func TestRewriteOfThePartialLine(t *testing.T) {
	head := droidHeader("t") + droidMessage(1, roleUser, "hello")
	path := writeTemp(t, []byte(head+`{"type":"message","id":"m2","timestamp":"2026-01-01T00:00:02Z","message":{"role":"user","content":"draft`))
	tr := droidTranscript(path)
	s := newTestSource(t, tr)
	got := drain(t, s)
	rewriteInPlace(t, path, head+droidMessage(2, roleUser, "final text"))
	got = append(got, drain(t, s)...)
	requireSameEvents(t, got, fresh(t, tr))
}
