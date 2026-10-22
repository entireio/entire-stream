package livestream_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// savedStream is one session's entry in the state file, as the client
// writes it.
type savedStream struct {
	StreamID string `json:"streamId"`
	LastSeq  int64  `json:"lastSeq"`
	LastAck  int64  `json:"lastAck"`
	Format   string `json:"format"`
	Closed   bool   `json:"closed"`
}

func readState(t *testing.T, path string) map[string]savedStream {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	var m map[string]savedStream
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("state file does not parse: %v\n%s", err, data)
	}
	return m
}

func writeState(t *testing.T, path string, m map[string]savedStream) {
	t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// windows is the GOOS where the state lock and file modes do not apply.
const windows = "windows"

func statePath(t *testing.T) string {
	return filepath.Join(t.TempDir(), ".entire", "tmp", "streaming.json")
}

func (fs *fakeServer) streamID(id string) string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.session(id).streamID
}

// postedEvents is how many events the POSTs of session s1 carried since
// post number from.
func (fs *fakeServer) postedEvents(from int) int {
	n := 0
	for _, p := range fs.postsOfS1()[from:] {
		n += p.events
	}
	return n
}

// sendPart streams events on a new stream of id and stops it once they are
// acked, leaving the stream open.
func sendPart(t *testing.T, h *harness, id string, events []livestream.Event) {
	t.Helper()
	s := h.open(id, newFakeSource(events...))
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Stop()
}

// finish waits for the stream to end on its session.close.
func finish(t *testing.T, s *livestream.Stream) {
	t.Helper()
	if err := waitDone(t, s); err != nil {
		t.Fatalf("stream ended with %v", err)
	}
}

func TestRestartResumesTheSameStream(t *testing.T) {
	path := statePath(t)
	h := newHarness(t, withState(path))
	all := session(6, true)
	sendPart(t, h, "s1", all[:4])
	streamID := h.fs.streamID("s1")
	if got := readState(t, path)["s1"]; got != (savedStream{StreamID: streamID, LastSeq: 4, LastAck: 4, Format: "fake/1"}) {
		t.Fatalf("saved %+v, want stream %s acked to 4", got, streamID)
	}
	if runtime.GOOS != windows {
		for p, want := range map[string]os.FileMode{path: 0o600, filepath.Dir(path): 0o700 | os.ModeDir} {
			if info, err := os.Stat(p); err != nil || info.Mode() != want {
				t.Errorf("%s: mode %v (%v), want %v", p, info.Mode(), err, want)
			}
		}
	}

	h.restart()
	before := len(h.fs.postsOfS1())
	src := newFakeSource(all...)
	finish(t, h.open("s1", src))
	if got := src.resetsSeen(); !slices.Equal(got, []int64{5}) {
		t.Errorf("ResetTo calls %v, want [5]: resume after the saved ack", got)
	}
	if got := h.fs.streamID("s1"); got != streamID {
		t.Errorf("stream %s after the restart, want the same %s", got, streamID)
	}
	if n := h.fs.postedEvents(before); n != len(all)-4 {
		t.Errorf("%d events posted after the restart, want %d: nothing resent", n, len(all)-4)
	}
	checkStored(t, h.fs, "s1", all)
	if got := readState(t, path)["s1"]; !got.Closed || got.LastAck != int64(len(all)) {
		t.Errorf("saved %+v after session.close, want closed at ack %d", got, len(all))
	}
}

// The server stored events but the process died before saving their ack:
// the resend is accepted as duplicates and the saved ack catches up.
func TestStateBehindTheServerIsCorrected(t *testing.T) {
	path := statePath(t)
	h := newHarness(t, withState(path))
	all := session(6, false)
	sendPart(t, h, "s1", all)
	h.c.Close()
	m := readState(t, path)
	e := m["s1"]
	e.LastSeq, e.LastAck = 3, 3
	m["s1"] = e
	writeState(t, path, m)

	h.restart()
	src := newFakeSource(all...)
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := src.resetsSeen(); !slices.Equal(got, []int64{4}) {
		t.Errorf("ResetTo calls %v, want [4]", got)
	}
	checkStored(t, h.fs, "s1", all)
	if got := readState(t, path)["s1"]; got.LastAck != int64(len(all)) || got.StreamID != e.StreamID {
		t.Errorf("saved %+v, want stream %s at ack %d", got, e.StreamID, len(all))
	}
}

// Each of these starts a new stream from seq 1 instead of resuming, and the
// server ends with the whole new sequence.
func TestNewStreamFromSeqOne(t *testing.T) {
	tests := []struct {
		name   string
		first  []livestream.Event // streamed by the first client; nil: none
		second func(*fakeSource)  // adjusts the second client's source
		after  func(*fakeSource)  // applied once the second stream has its first acks
		want   []livestream.Event // the new stream's events on the server
		report string             // a report containing this, if any
	}{
		{name: "no saved stream", want: session(3, false)},
		{
			name:   "format changed",
			first:  session(3, false),
			second: func(f *fakeSource) { f.format = "fake/2" },
			want:   session(3, false), report: "format changed",
		},
		{name: "closed", first: session(2, true), want: session(4, true)},
		{
			name:  "source shorter than the saved ack",
			first: session(5, false), want: session(2, false),
			report: "starting a new stream",
		},
		{
			name:   "source replaced mid-stream",
			first:  session(2, false),
			after:  func(f *fakeSource) { f.replace(session(1, false)...) },
			want:   session(1, false),
			report: "replaced",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			h := newHarness(t, withState(path))
			var oldID string
			if tt.first != nil {
				s := h.open("s1", newFakeSource(tt.first...))
				if err := s.Flush(t.Context()); err != nil {
					t.Fatal(err)
				}
				s.Stop()
				oldID = h.fs.streamID("s1")
			}
			h.restart()
			second := tt.want
			if tt.after != nil {
				second = session(4, false) // resumes, then is replaced
			}
			src := newFakeSource(second...)
			if tt.second != nil {
				tt.second(src)
			}
			s := h.open("s1", src)
			if err := s.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
			if tt.after != nil {
				tt.after(src)
				eventually(t, "the new stream", func() bool { return h.fs.streamID("s1") != oldID && len(h.fs.stored("s1")) == len(tt.want) })
				if err := s.Flush(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			newID := h.fs.streamID("s1")
			if newID <= oldID {
				t.Errorf("stream %q, want a new one after %q", newID, oldID)
			}
			if resets := src.resetsSeen(); resets[len(resets)-1] != 1 {
				t.Errorf("ResetTo calls %v, want the last to be 1", resets)
			}
			checkStored(t, h.fs, "s1", tt.want)
			wantSaved := savedStream{StreamID: newID, LastSeq: int64(len(tt.want)), LastAck: int64(len(tt.want)), Format: src.Format(),
				Closed: tt.want[len(tt.want)-1].Kind == closeEvent().Kind}
			if got := readState(t, path)["s1"]; got != wantSaved {
				t.Errorf("saved %+v, want %+v", got, wantSaved)
			}
			if tt.report != "" && !h.reported(tt.report) {
				t.Errorf("reports %q, want one with %q", h.reports, tt.report)
			}
		})
	}
}

func TestCorruptStateStartsNewStreams(t *testing.T) {
	path := statePath(t)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"s1": {"streamId": "01J`), 0o600); err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, withState(path))
	if !h.reported("corrupt") {
		t.Errorf("reports %q, want the corrupt state", h.reports)
	}
	src := newFakeSource(session(2, false)...)
	if err := h.open("s1", src).Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := src.resetsSeen(); !slices.Equal(got, []int64{1}) {
		t.Errorf("ResetTo calls %v, want [1]", got)
	}
	checkStored(t, h.fs, "s1", session(2, false))
	if got := readState(t, path)["s1"]; got.LastAck != 3 {
		t.Errorf("saved %+v, want the corrupt file replaced with ack 3", got)
	}
}

// A state file holding JSON null decodes without an error but to no map: it
// is treated as corrupt, and the next write replaces it.
func TestNullStateStartsNewStreams(t *testing.T) {
	path := statePath(t)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("null\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, withState(path))
	if !h.reported("corrupt") {
		t.Errorf("reports %q, want the corrupt state", h.reports)
	}
	if err := h.open("s1", newFakeSource(session(2, false)...)).Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkStored(t, h.fs, "s1", session(2, false))
	if got := readState(t, path)["s1"]; got.LastAck != 3 {
		t.Errorf("saved %+v, want the null file replaced with ack 3", got)
	}
}

func TestSecondClientOnTheSameStateIsRefused(t *testing.T) {
	path := statePath(t)
	h := newHarness(t, withState(path))
	h.open("s1", newFakeSource())

	if runtime.GOOS == windows {
		t.Skip("the state lock is not enforced on Windows")
	}
	second := livestream.NewClient(h.cfg)
	defer second.Close()
	_, err := second.Open(t.Context(), "s2", newFakeSource())
	if !errors.Is(err, livestream.ErrStateLocked) || !strings.Contains(err.Error(), path+".lock") {
		t.Fatalf("Open on a second client: %v, want ErrStateLocked naming %s.lock", err, path)
	}

	h.c.Close()
	third := livestream.NewClient(h.cfg)
	defer third.Close()
	s, err := third.Open(t.Context(), "s2", newFakeSource())
	if err != nil {
		t.Fatalf("Open after the first client closed: %v", err)
	}
	s.Stop()
	if _, err := h.c.Open(t.Context(), "s3", newFakeSource()); err == nil {
		t.Error("Open on a closed client succeeded")
	}
}

// The state file is replaced by rename after every ack: a reader never sees
// a partial file, no temporary file is left, and a failed write leaves the
// old file.
func TestStateWritesAreAtomic(t *testing.T) {
	path := statePath(t)
	h := newHarness(t, withState(path))
	src := newFakeSource(openEvent())
	s := h.open("s1", src)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var bad []string
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			data, err := os.ReadFile(path)
			if err != nil {
				continue // not written yet
			}
			if !json.Valid(data) {
				bad = append(bad, string(data))
			}
		}
	})
	for i := 1; i <= 30; i++ {
		src.add(recordEvent(i))
		if err := s.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if len(bad) > 0 {
		t.Fatalf("read %d partial state files, e.g. %q", len(bad), bad[0])
	}
	if got := readState(t, path)["s1"]; got.LastAck != 31 {
		t.Fatalf("saved %+v, want ack 31", got)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "streaming.json" && e.Name() != "streaming.json.lock" {
			t.Errorf("left %s in the state directory", e.Name())
		}
	}

	if runtime.GOOS == windows || os.Geteuid() == 0 {
		t.Skip("directory permissions do not stop writes here")
	}
	dir := filepath.Dir(path)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Error(err)
		}
	})
	src.add(recordEvent(31))
	if err := s.Flush(t.Context()); err != nil {
		t.Fatalf("a failed state write stopped the stream: %v", err)
	}
	if !h.reported("cannot save the stream state") {
		t.Errorf("reports %q, want the failed write", h.reports)
	}
	if got := readState(t, path)["s1"]; got.LastAck != 31 {
		t.Errorf("saved %+v after a failed write, want the old file with ack 31", got)
	}
}

func TestSessionsShareTheStateFile(t *testing.T) {
	path := statePath(t)
	h := newHarness(t, withState(path))
	ids := []string{"a", "b", "c"}
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			s, err := h.c.Open(t.Context(), id, newFakeSource(session(i+1, false)...))
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Stop()
			if err := s.Flush(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	saved := readState(t, path)
	for i, id := range ids {
		if got := saved[id]; got.LastAck != int64(i+2) || got.StreamID != h.fs.streamID(id) {
			t.Errorf("saved %s = %+v, want stream %s at ack %d", id, got, h.fs.streamID(id), i+2)
		}
	}

	h.restart()
	for i, id := range ids {
		all := session(i+1, true)
		src := newFakeSource(all...)
		finish(t, h.open(id, src))
		if got := src.resetsSeen(); !slices.Equal(got, []int64{int64(i + 3)}) {
			t.Errorf("%s: ResetTo calls %v, want [%d]", id, got, i+3)
		}
		checkStored(t, h.fs, id, all)
	}
	saved = readState(t, path)
	for _, id := range ids {
		if !saved[id].Closed {
			t.Errorf("saved %s = %+v, want closed", id, saved[id])
		}
	}
}

// The server stored run 1's session.close but its ack was lost; Claude then
// resumed the session. The server refuses the resumed events as
// session_closed: a new stream carries the whole new sequence instead of the
// stream ending as finished.
func TestLostCloseAckThenResumeStartsANewStream(t *testing.T) {
	path := statePath(t)
	h := newHarness(t, withState(path))
	finish(t, h.open("s1", newFakeSource(session(3, true)...)))
	oldID := h.fs.streamID("s1")
	h.c.Close()
	m := readState(t, path)
	e := m["s1"]
	e.LastAck, e.LastSeq, e.Closed = 4, 5, false
	m["s1"] = e
	writeState(t, path, m)

	h.restart()
	want := session(6, false)
	s := h.open("s1", newFakeSource(want...))
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if newID := h.fs.streamID("s1"); newID <= oldID {
		t.Errorf("stream %q, want a new one after %q", newID, oldID)
	}
	checkStored(t, h.fs, "s1", want)
	if !h.reported("earlier run's session.close; starting a new stream") {
		t.Errorf("reports %q, want the new stream explained", h.reports)
	}
	select {
	case <-s.Done():
		t.Error("the resumed stream ended")
	default:
	}
}

// A symbolic link planted where the state directory, the state file or its
// lock go is refused, and nothing is written through it.
func TestSymlinkedStateIsRefused(t *testing.T) {
	if runtime.GOOS == windows {
		t.Skip("symbolic links need privileges on Windows")
	}
	for _, tt := range []struct {
		name string
		link func(t *testing.T, path, outside string) // plants the link
	}{
		{"state file", func(t *testing.T, path, outside string) { symlink(t, outside, path) }},
		{"lock file", func(t *testing.T, path, outside string) { symlink(t, outside, path+".lock") }},
		{"state directory", func(t *testing.T, path, outside string) {
			if err := os.Remove(filepath.Dir(path)); err != nil {
				t.Fatal(err)
			}
			symlink(t, filepath.Dir(outside), filepath.Dir(path))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := statePath(t)
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			outside := filepath.Join(t.TempDir(), "outside")
			tt.link(t, path, outside)
			h := newHarness(t, withState(path))
			if err := h.c.Err(); err == nil || !strings.Contains(err.Error(), "symbolic links are refused") {
				t.Fatalf("Err() = %v, want the link refused", err)
			}
			if entries, err := os.ReadDir(filepath.Dir(outside)); err != nil || len(entries) != 0 {
				t.Fatalf("written outside the checkout: %v %v", entries, err)
			}
		})
	}
}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}
