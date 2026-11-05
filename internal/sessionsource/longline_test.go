package sessionsource

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// testMaxLine stands in for maxLine, so an over-long line is small enough to
// write in a test: over every fixture line (at most 103 KiB), and over one
// read, so an over-long line takes several.
const testMaxLine = 128 << 10

// overlongLine is a Claude user message line of n bytes before its newline,
// which would give a records event if it were streamed.
func overlongLine(n int) []byte {
	const head = `{"type":"user","timestamp":"2026-03-18T00:30:00.000Z","message":{"role":"user","content":"`
	const tail = `"}}`
	return []byte(head + strings.Repeat("x", n-len(head)-len(tail)) + tail + "\n")
}

// splitAtMiddleLine cuts data after its middle line; lineNo is the number
// a line inserted there gets.
func splitAtMiddleLine(data []byte) (before, after []byte, lineNo int) {
	k := bytes.Count(data, []byte("\n")) / 2
	off := 0
	for range k {
		off += bytes.IndexByte(data[off:], '\n') + 1
	}
	return data[:off], data[off:], k + 1
}

func concat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

// longLineCase is a fixture with an over-long line in its middle.
type longLineCase struct {
	before, long, after []byte
	lineNo              int
}

func newLongLineCase(t *testing.T, fixture string) longLineCase {
	t.Helper()
	before, after, n := splitAtMiddleLine(readFixture(t, fixture))
	return longLineCase{before: before, long: overlongLine(1 << 20), after: after, lineNo: n}
}

func (c longLineCase) with() []byte { return concat(c.before, c.long, c.after) }

// straight is a straight read of the fixture with the long line replaced by
// an empty one, under the real limit: what streaming the long line's
// transcript must give.
func (c longLineCase) straight(t *testing.T) []livestream.Event {
	t.Helper()
	return drain(t, newTestSource(t, fileTranscript(writeTemp(t, concat(c.before, []byte("\n"), c.after)))))
}

// newLimitedSource is a source of path with the line limit testMaxLine,
// collecting what it reports.
func newLimitedSource(t *testing.T, path string) (*source, *[]string) {
	t.Helper()
	s := newTestSource(t, fileTranscript(path))
	s.maxLine = testMaxLine
	reports := new([]string)
	s.report = func(msg string) { *reports = append(*reports, msg) }
	return s, reports
}

func requireOneReport(t *testing.T, reports []string, lineNo int) {
	t.Helper()
	want := fmt.Sprintf("session %s: transcript line %d is over", fileTranscript("").SessionID, lineNo)
	if len(reports) != 1 || !strings.HasPrefix(reports[0], want) || !strings.HasSuffix(reports[0], "; not streamed (the checkpoint keeps it)") {
		t.Fatalf("reports %q, want one starting %q", reports, want)
	}
}

func TestOverlongLineIsSkipped(t *testing.T) {
	t.Parallel()
	lineKeysAfter := false
	for _, path := range fixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			c := newLongLineCase(t, path)
			s, reports := newLimitedSource(t, writeTemp(t, c.with()))
			got := drain(t, s)
			want := c.straight(t)
			requireSameEvents(t, got, want)
			requireOneReport(t, *reports, c.lineNo)

			// The events are those of the fixture without the line: the same
			// before it, and as many after it.
			without := drain(t, newTestSource(t, fileTranscript(writeTemp(t, concat(c.before, c.after)))))
			// (k counts records events only, so the prefix may end early.)
			k := 1 + producingLines(c.before)[bytes.Count(c.before, []byte("\n"))]
			if len(got) != len(without) {
				t.Fatalf("%d events, the fixture without the line has %d", len(got), len(without))
			}
			requireSameEvents(t, got[:k], without[:k])
			// After it, line-derived keys count the skipped line, as Convert
			// does for the transcript with that line empty.
			for _, e := range got[k:] {
				lineKeysAfter = lineKeysAfter || bytes.Contains(e.Body, []byte(`@L`))
			}
			wantFold, err := transcript.Convert(concat(c.before, []byte("\n"), c.after), foldOpts)
			if err != nil {
				t.Fatal(err)
			}
			f := transcript.NewFolder(foldOpts)
			for _, e := range recordsEvents(got) {
				if _, err := f.Apply(decodeRecords(t, e)); err != nil {
					t.Fatal(err)
				}
			}
			if !bytes.Equal(f.Lines(), wantFold) {
				t.Fatal("folded records differ from Convert of the transcript with the line empty")
			}
		})
	}
	if !lineKeysAfter {
		t.Fatal("no fixture has a line-derived key after the long line: the key check checks nothing")
	}
}

func TestResetToAcrossOverlongLine(t *testing.T) {
	t.Parallel()
	for _, path := range fixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()
			c := newLongLineCase(t, path)
			s, reports := newLimitedSource(t, writeTemp(t, c.with()))
			s.Ended()
			straight := drain(t, s)
			for n := int64(1); n <= int64(len(straight))+1; n++ {
				if err := s.ResetTo(n); err != nil {
					t.Fatalf("ResetTo(%d): %v", n, err)
				}
				requireSameEvents(t, drain(t, s), straight[n-1:])
			}
			requireOneReport(t, *reports, c.lineNo)
		})
		t.Run(filepath.Base(path)+" inside it at EOF", func(t *testing.T) {
			t.Parallel()
			c := newLongLineCase(t, path)
			with := c.with()
			inside := len(c.before) + len(c.long)/2
			live := writeTemp(t, with[:inside])
			s, reports := newLimitedSource(t, live)
			partial := drain(t, s)
			for n := int64(1); n <= int64(len(partial))+1; n++ {
				if err := s.ResetTo(n); err != nil {
					t.Fatalf("ResetTo(%d): %v", n, err)
				}
				requireSameEvents(t, drain(t, s), partial[n-1:])
			}
			appendFile(t, live, with[inside:])
			s.Changed()
			requireSameEvents(t, append(partial, drain(t, s)...), c.straight(t))
			requireOneReport(t, *reports, c.lineNo)
		})
	}
}

func TestRandomChunksSplitOverlongLine(t *testing.T) {
	for _, path := range fixtures {
		t.Run(filepath.Base(path), func(t *testing.T) {
			c := newLongLineCase(t, path)
			data := c.with()
			want := c.straight(t)
			for seed := range uint64(4) {
				live := writeTemp(t, nil)
				s, reports := newLimitedSource(t, live)
				rng := rand.New(rand.NewPCG(seed, 2))
				// Small chunks split the line across many reads; large ones
				// also bring it whole, newline and all, in one read.
				most := []int{8 << 10, 300 << 10}[seed%2]
				var got []livestream.Event
				for written := 0; written < len(data); {
					n := min(len(data)-written, 1+rng.IntN(most))
					appendFile(t, live, data[written:written+n])
					written += n
					s.Changed()
					got = append(got, drain(t, s)...)
				}
				requireSameEvents(t, got, want)
				requireOneReport(t, *reports, c.lineNo)
			}
		})
	}
}

func TestNeverEndingLineKeepsMemoryBounded(t *testing.T) {
	c := newLongLineCase(t, fixtures[0])
	live := writeTemp(t, concat(c.before, c.long[:len(c.long)-1]))
	s, reports := newLimitedSource(t, live)
	got := drain(t, s)
	more := bytes.Repeat([]byte("x"), 256<<10)
	for i := range 64 { // 16 MiB more of the same line
		appendFile(t, live, more)
		s.Changed()
		if e := drain(t, s); len(e) != 0 {
			t.Fatalf("append %d: %d events from an incomplete line", i, len(e))
		}
		if bound := testMaxLine + 1 + readChunk; cap(s.buf) > bound {
			t.Fatalf("append %d: buffer capacity %d, want at most %d", i, cap(s.buf), bound)
		}
	}
	if len(*reports) != 0 {
		t.Fatalf("reported %q before the line ended", *reports)
	}
	// Its newline ends it, and the lines after it stream.
	appendFile(t, live, concat([]byte("\n"), c.after))
	s.Changed()
	requireSameEvents(t, append(got, drain(t, s)...), c.straight(t))
	requireOneReport(t, *reports, c.lineNo)
}

func TestLineAtTheLimitIsStreamed(t *testing.T) {
	const limit = 1 << 20
	for _, tt := range []struct {
		size   int // bytes before the newline
		events int // after session.open
	}{
		{limit, 1},
		{limit + 1, 0},
	} {
		line := overlongLine(tt.size)
		for _, split := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d bytes, newline written later %v", tt.size, split), func(t *testing.T) {
				first := line
				if split {
					first = line[:tt.size]
				}
				live := writeTemp(t, first)
				s, reports := newLimitedSource(t, live)
				s.maxLine = limit
				got := drain(t, s)
				if split {
					appendFile(t, live, []byte("\n"))
					got = append(got, drain(t, s)...)
				}
				if len(got) != 1+tt.events {
					t.Fatalf("%d events, want session.open and %d", len(got), tt.events)
				}
				if tt.events == 0 {
					requireOneReport(t, *reports, 1)
					if !strings.Contains((*reports)[0], " is over 1 MiB;") {
						t.Fatalf("report %q does not give the limit as 1 MiB", (*reports)[0])
					}
				} else if len(*reports) != 0 {
					t.Fatalf("reported %q for a line at the limit", *reports)
				}
			})
		}
	}
}

func TestLineLimitIs64MiB(t *testing.T) {
	if s := newTestSource(t, fileTranscript(fixtures[0])); s.maxLine != 64<<20 {
		t.Fatalf("line limit %d, want 64 MiB", s.maxLine)
	}
}
