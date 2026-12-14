package sessionsource

// Performance tests (work budgets): what reading a transcript costs, counted
// (bytes read, opens of its path, bytes allocated, heap), not timed, so the
// bounds hold on any machine and change only when the design does: every
// read is driven by the test (Changed, then Next), and the heap is sampled
// at each POST, not on a timer. The transcripts are
// generated (a line adapter, lines that redact clean once): the cost measured
// is this package's and livestream's, not the CLI's adapters'.
//
// How to read them: each logs its measured counts beside its bounds (mise
// run test:perf). A failure means a change does more work for the same input
// than the design allows, never that a run was slow. A change of design that
// moves a bound updates it in the same commit, saying why.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// largeSize is the large transcript of the size budgets: big enough that a
// cost growing with the file is plain beside smallSize's (64 times), small
// enough to write and read in about a second under -race (200 MB took too
// long there).
const (
	smallSize = 1 << 20
	largeSize = 64 << 20
)

// budgetAdapter turns each line into one message record carrying the line.
type budgetAdapter struct{ n int }

func (a *budgetAdapter) Feed(line []byte) []transcript.Record {
	a.n++
	return []transcript.Record{{Op: transcript.OpMessage, ID: fmt.Sprintf("l%d", a.n), Content: json.RawMessage(strings.TrimSpace(string(line)))}}
}

// budgetLine is a transcript line of about size bytes, newline included.
func budgetLine(size int) []byte {
	const head = `{"pad":"`
	return []byte(head + strings.Repeat("x", max(size-len(head)-3, 0)) + "\"}\n")
}

// writeLines writes n lines of lineSize bytes to path (appending), and
// returns how many bytes it wrote.
func writeLines(t *testing.T, path string, n, lineSize int) int64 {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	line := budgetLine(lineSize)
	for range n {
		if _, err := w.Write(line); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return int64(n * len(line))
}

// countedTranscript is path's transcript read with budgetAdapter, counting
// the opens of its path.
func countedTranscript(path string, neverReplaced bool, opens *atomic.Int64) Transcript {
	return Transcript{
		SessionID:     "budget",
		Agent:         "Test",
		NewAdapter:    func() Adapter { return &budgetAdapter{} },
		Open:          func() (*os.File, error) { opens.Add(1); return openShared(path) },
		NeverReplaced: neverReplaced,
	}
}

// readAll takes every event the source has now, discarding them, and
// returns how many.
func readAll(t *testing.T, s *source) int {
	t.Helper()
	n := 0
	for {
		_, ok, err := s.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return n
		}
		n++
	}
}

// 10,000 lines in 20 bursts, one in 25 of them 100 KB, each burst read at
// its wake: the transcript is read once (every byte once, plus at most the
// fixed tail check per wake), its path opened at most once per wake, and
// off Windows, or for an agent that never replaces it, read through one
// handle all along.
//
// It fails when a wake reads more than what was appended (the transcript
// reread from the start, a whole-file check), when the path is opened more
// than once per wake (an extra open or stat by path), or when off Windows
// the transcript is closed and reopened between reads again (park no
// longer Windows-only).
func TestTranscriptReadBudget(t *testing.T) {
	t.Parallel() // it counts this source's reads and opens only
	const (
		bursts   = 20
		perBurst = 500
		bigEvery = 25
	)
	for _, neverReplaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("NeverReplaced=%v", neverReplaced), func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "t.jsonl")
			var opens atomic.Int64
			s := newTestSource(t, countedTranscript(path, neverReplaced, &opens))
			var size int64
			events := 0
			var handle *os.File
			for range bursts {
				for range perBurst / bigEvery {
					size += writeLines(t, path, bigEvery-1, 200)
					size += writeLines(t, path, 1, 100<<10)
				}
				s.Changed()
				events += readAll(t, s)
				switch {
				case s.parks():
					if s.f != nil {
						t.Fatal("the transcript is open between reads, want it parked")
					}
				case s.f == nil:
					t.Fatal("the transcript was closed between reads, want it kept open")
				case handle == nil:
					handle = s.f
				case s.f != handle:
					t.Fatal("the transcript was reopened for reading, want one handle all along")
				}
			}
			if want := 1 + bursts*perBurst; events != want {
				t.Fatalf("%d events, want %d", events, want)
			}
			// Each wake checks the last 1 KiB read (tailSize) before reading on.
			if maxRead := size + bursts*tailSize; s.bytesRead < size || s.bytesRead > maxRead {
				t.Errorf("read %d bytes of a %d-byte transcript, want each once, plus at most %d per wake", s.bytesRead, size, tailSize)
			}
			// The first open, then one per wake: the path's identity checked,
			// or the parked transcript reopened. Kept open on Windows, none.
			maxOpens := int64(1 + bursts)
			if !s.parks() && runtime.GOOS == "windows" {
				maxOpens = 1
			}
			if n := opens.Load(); n > maxOpens {
				t.Errorf("%d opens of the transcript's path in %d wakes, want at most %d", n, bursts, maxOpens)
			}
			t.Logf("%d bytes in %d wakes: %d bytes read, %d opens (bounds %d, %d)", size, bursts, s.bytesRead, opens.Load(), size+bursts*tailSize, maxOpens)
		})
	}
}

// wakeCost is what reading one line appended to a transcript of size bytes
// costs, once everything before it was read: bytes read, opens, and bytes
// allocated by the process meanwhile (which sees a read the source doesn't
// count, as of a second handle on the file).
func wakeCost(t *testing.T, size int64, neverReplaced bool) (read, opens int64, alloc uint64) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.jsonl")
	writeLines(t, path, int(size/1024), 1024)
	var n atomic.Int64
	s := newTestSource(t, countedTranscript(path, neverReplaced, &n))
	readAll(t, s)
	writeLines(t, path, 1, 1024)
	before, opensBefore := s.bytesRead, n.Load()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	allocBefore := m.TotalAlloc
	s.Changed()
	if got := readAll(t, s); got != 1 {
		t.Fatalf("%d events after one line appended, want 1", got)
	}
	runtime.ReadMemStats(&m)
	return s.bytesRead - before, n.Load() - opensBefore, m.TotalAlloc - allocBefore
}

// maxWakeAlloc bounds what a wake allocates: the line, its event, the tail
// check, and what else the process allocates meanwhile (nothing else runs:
// the test is not parallel). Reading the 64 MiB transcript is 64 times more.
const maxWakeAlloc = 1 << 20

// A wake costs the same however long the transcript already is: the line
// appended, the fixed tail check, and at most one open of its path.
//
// It fails when anything done at a wake scales with the transcript: a
// reread from line 1, a scan or digest of the whole file, a check reading
// more than the fixed tail, even through a handle the source doesn't count
// (the bytes allocated show it). The 1 MiB and 64 MiB numbers side by side
// show it: equal is O(1) per wake, 64 times more is O(file).
// Not parallel: the bytes allocated are the process's.
func TestWakeCostIndependentOfTranscriptSize(t *testing.T) {
	for _, neverReplaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("NeverReplaced=%v", neverReplaced), func(t *testing.T) {
			smallRead, smallOpens, _ := wakeCost(t, smallSize, neverReplaced)
			largeRead, largeOpens, largeAlloc := wakeCost(t, largeSize, neverReplaced)
			if smallRead != largeRead || smallOpens != largeOpens {
				t.Errorf("a wake read %d bytes and opened %d times on %d bytes, %d and %d on %d: want the same",
					smallRead, smallOpens, smallSize, largeRead, largeOpens, largeSize)
			}
			if maxRead := int64(1024 + tailSize); largeRead > maxRead || largeOpens > 1 {
				t.Errorf("a wake read %d bytes and opened %d times, want at most %d bytes (the line and the tail check) and one open", largeRead, largeOpens, maxRead)
			}
			if largeAlloc > maxWakeAlloc {
				t.Errorf("a wake allocated %d bytes on %d bytes, want at most %d: something reads the transcript", largeAlloc, largeSize, maxWakeAlloc)
			}
			t.Logf("a wake reads %d bytes, opens %d times and allocates %d bytes, on %d or %d bytes (bound %d allocated)",
				largeRead, largeOpens, largeAlloc, smallSize, largeSize, maxWakeAlloc)
		})
	}
}

// budgetIngest is a minimal ingest: it acks each POST's last seq when its
// seqs follow on, and counts the events. At each POST it samples the live
// heap after a GC: the samples follow the stream's progress, whatever the
// machine's speed.
type budgetIngest struct {
	mu     sync.Mutex
	acked  int64
	posts  int
	gapped bool
	peak   uint64 // the largest live heap sampled
}

func (in *budgetIngest) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []struct {
			Seq int64 `json:"seq"`
		} `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	in.peak = max(in.peak, m.HeapAlloc)
	in.posts++
	for _, e := range req.Events {
		switch {
		case e.Seq == in.acked+1:
			in.acked = e.Seq
		case e.Seq > in.acked+1:
			in.gapped = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"ack":%d}`, in.acked)
}

// budgetCredentials sends to a test ingest.
type budgetCredentials struct{ url string }

func (c budgetCredentials) Token(context.Context) (string, error)          { return "tok", nil }
func (c budgetCredentials) Target(context.Context) (string, string, error) { return c.url, "repo", nil }
func (budgetCredentials) RefreshToken(context.Context) error               { return nil }
func (budgetCredentials) RefreshTarget(context.Context) error              { return nil }

// streamPeakHeap streams a transcript of size bytes end to end (source,
// client, an httptest ingest) and returns the peak live heap seen, sampled
// after a GC at each POST.
func streamPeakHeap(t *testing.T, size int64) uint64 {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.jsonl")
	lines := int(size / 1024)
	writeLines(t, path, lines, 1024)
	in := &budgetIngest{}
	srv := httptest.NewServer(in)
	t.Cleanup(srv.Close)
	// A budget past the transcript: it streams whole, not windowed.
	client := livestream.NewClient(livestream.Config{Credentials: budgetCredentials{url: srv.URL}, FlushDelay: time.Millisecond, WindowBudget: 1 << 40})
	t.Cleanup(client.Close)

	var opens atomic.Int64
	sess, err := NewStarter(client, Options{}).Start(t.Context(), countedTranscript(path, false, &opens))
	if err != nil {
		t.Fatal(err)
	}
	sess.Ended()
	if err := sess.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if want := int64(lines + 2); in.acked != want || in.gapped {
		t.Fatalf("the ingest has %d events (gaps: %v), want %d", in.acked, in.gapped, want)
	}
	return in.peak
}

// maxPeakHeap bounds the live heap while a transcript streams, whatever its
// length: the send buffer (up to 1 MiB of events, 500 events), a POST's
// body (up to 3 MiB) and its copy in flight, the read buffer, the test's
// own ingest decoding a body, and the runtime's and test's baseline.
const maxPeakHeap = 32 << 20

// Streaming a long transcript end to end keeps the heap within a bound that
// doesn't grow with the transcript: nothing holds what was sent.
// Not parallel: the heap measured is the process's.
//
// It fails when something keeps what was already read or sent: the send
// buffer no longer bounded (taking from the source past 500 events or
// 1 MiB), acked events kept, the whole transcript read into memory, a cache
// growing per line without its cap (the clean-line digests are capped).
func TestMemoryFlatOnLongTranscript(t *testing.T) {
	small := streamPeakHeap(t, smallSize)
	large := streamPeakHeap(t, largeSize)
	if large > maxPeakHeap {
		t.Errorf("peak heap %d MiB streaming %d MiB, want at most %d MiB whatever the length", large>>20, largeSize>>20, maxPeakHeap>>20)
	}
	t.Logf("peak live heap: %.1f MiB for %d MiB, %.1f MiB for %d MiB (bound %d MiB)",
		float64(small)/(1<<20), smallSize>>20, float64(large)/(1<<20), largeSize>>20, maxPeakHeap>>20)
}

// resumeReadsFromTheStart is how a stream resumes today: ResetTo rereads
// the transcript from line 1 (adapter keys are stable only from there), so
// its cost grows with the transcript. Follow-up 70 (resume from a saved
// offset) makes it false; the test then asserts a resume's cost is the same
// on a small and a large transcript.
const resumeReadsFromTheStart = true

// resumeCost is the bytes ResetTo reads to resume after every event of a
// transcript of size bytes.
func resumeCost(t *testing.T, size int64) int64 {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.jsonl")
	lines := int(size / 1024)
	writeLines(t, path, lines, 1024)
	var opens atomic.Int64
	s := newTestSource(t, countedTranscript(path, false, &opens))
	if err := s.ResetTo(int64(lines + 2)); err != nil { // after session.open and every line
		t.Fatal(err)
	}
	if _, ok, err := s.Next(); ok || err != nil {
		t.Fatalf("Next after resuming at the end: %v %v, want nothing", ok, err)
	}
	return s.bytesRead
}

// Resuming a stream late in a transcript (ResetTo after its last event)
// costs, in bytes read: today the whole transcript (resumeReadsFromTheStart).
//
// Today it fails only when a resume reads less than the whole transcript:
// good news (follow-up 70 done, or a part of it), so flip
// resumeReadsFromTheStart. After that it fails when a resume's cost grows
// with the transcript again.
func TestResumeCostOnALargeTranscript(t *testing.T) {
	t.Parallel() // it counts this source's reads and opens only
	small, large := resumeCost(t, smallSize), resumeCost(t, largeSize)
	t.Logf("resuming after the last event reads %d bytes of %d, %d bytes of %d", small, smallSize, large, largeSize)
	if resumeReadsFromTheStart {
		if small < smallSize || large < largeSize {
			t.Errorf("a resume read %d and %d bytes, want each whole transcript (%d, %d): the reread ResetTo does today", small, large, smallSize, largeSize)
		}
		return
	}
	if small != large {
		t.Errorf("a resume read %d bytes of %d and %d of %d, want the same", small, smallSize, large, largeSize)
	}
}
