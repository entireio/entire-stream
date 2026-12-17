package livestream_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// savedStream is one session's state file, as the client writes it.
type savedStream struct {
	SessionID string `json:"sessionId"`
	StreamID  string `json:"streamId"`
	LastSeq   int64  `json:"lastSeq"`
	LastAck   int64  `json:"lastAck"`
	Format    string `json:"format"`
	Target    string `json:"target"`
	Version   string `json:"version"`
	Closed    bool   `json:"closed"`
	SourcePos int64  `json:"sourcePos"`
}

// readState reads every session's state file in dir, by session ID.
func readState(t *testing.T, dir string) map[string]savedStream {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]savedStream{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read state: %v", err)
		}
		var e savedStream
		if err := json.Unmarshal(data, &e); err != nil {
			t.Fatalf("state file %s does not parse: %v\n%s", f, err, data)
		}
		m[e.SessionID] = e
	}
	return m
}

// writeState replaces session id's state file in dir (an ID that is its
// own file name).
func writeState(t *testing.T, dir, id string, e savedStream) {
	t.Helper()
	e.SessionID = id
	data, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, id+".json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// windows is the GOOS where file modes do not apply and symbolic links
// need privileges.
const windows = "windows"

func stateDir(t *testing.T) string {
	return filepath.Join(t.TempDir(), ".entire", "tmp", "streams")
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

// sendPart streams events on a new stream of session s1 and stops it once
// they are acked, leaving the stream open.
func sendPart(t *testing.T, h *harness, events []livestream.Event) {
	t.Helper()
	s := h.open("s1", newFakeSource(events...))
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
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	all := session(6, true)
	sendPart(t, h, all[:4])
	streamID := h.fs.streamID("s1")
	target := testRepo + " " + h.fs.srv.URL + "/"
	if got := readState(t, dir)["s1"]; got != (savedStream{SessionID: "s1", StreamID: streamID, LastSeq: 4, LastAck: 4, Format: "fake/1", Target: target}) {
		t.Fatalf("saved %+v, want stream %s acked to 4", got, streamID)
	}
	if runtime.GOOS != windows {
		for p, want := range map[string]os.FileMode{filepath.Join(dir, "s1.json"): 0o600, dir: 0o700 | os.ModeDir} {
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
	if got := readState(t, dir)["s1"]; !got.Closed || got.LastAck != int64(len(all)) {
		t.Errorf("saved %+v after session.close, want closed at ack %d", got, len(all))
	}
}

// The server stored events but the process died before saving their ack:
// the resend is accepted as duplicates and the saved ack catches up.
func TestStateBehindTheServerIsCorrected(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	all := session(6, false)
	sendPart(t, h, all)
	h.c.Close()
	e := readState(t, dir)["s1"]
	e.LastSeq, e.LastAck = 3, 3
	writeState(t, dir, "s1", e)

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
	if got := readState(t, dir)["s1"]; got.LastAck != int64(len(all)) || got.StreamID != e.StreamID {
		t.Errorf("saved %+v, want stream %s at ack %d", got, e.StreamID, len(all))
	}
}

// Each of these starts a new stream from seq 1 instead of resuming, and the
// server ends with the whole new sequence.
func TestNewStreamFromSeqOne(t *testing.T) {
	tests := []struct {
		name           string
		first          []livestream.Event // streamed by the first client; nil: none
		originalFormat string
		second         func(*fakeSource)  // adjusts the second client's source
		after          func(*fakeSource)  // applied once the second stream has its first acks
		want           []livestream.Event // the new stream's events on the server
		report         string             // a report containing this, if any
	}{
		{name: "no saved stream", want: session(3, false)},
		{
			name:           "Claude plugin prompt format changed",
			originalFormat: "claude/2",
			first:          session(3, false),
			second:         func(f *fakeSource) { f.format = "claude/3" },
			want:           session(3, false), report: "format changed",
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
			dir := stateDir(t)
			h := newHarness(t, withState(dir))
			var oldID string
			if tt.first != nil {
				first := newFakeSource(tt.first...)
				if tt.originalFormat != "" {
					first.format = tt.originalFormat
				}
				s := h.open("s1", first)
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
			s.Stop() // writes the last ack's state, if still pending
			wantSaved := savedStream{SessionID: "s1", StreamID: newID, LastSeq: int64(len(tt.want)), LastAck: int64(len(tt.want)), Format: src.Format(),
				Target: testRepo + " " + h.fs.srv.URL + "/", Closed: tt.want[len(tt.want)-1].Kind == closeEvent().Kind}
			if got := readState(t, dir)["s1"]; got != wantSaved {
				t.Errorf("saved %+v, want %+v", got, wantSaved)
			}
			if tt.report != "" && !h.reported(tt.report) {
				t.Errorf("reports %q, want one with %q", h.reports, tt.report)
			}
		})
	}
}

// A corrupt state file, or one that is not the session's, is reported and
// starts a new stream; the next write replaces it.
func TestBadStateStartsANewStream(t *testing.T) {
	for _, tt := range []struct{ name, content, report string }{
		{"corrupt", `{"sessionId": "s1", "streamId": "01J`, "corrupt"},
		{"null", "null\n", "invalid saved stream"},
		{"another session's", `{"sessionId": "s2", "streamId": "01JZZZZZZZZZZZZZZZZZZZZZZZ", "lastSeq": 9, "lastAck": 9, "format": "fake/1"}`, "invalid saved stream"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := stateDir(t)
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "s1.json"), []byte(tt.content), 0o600); err != nil {
				t.Fatal(err)
			}
			h := newHarness(t, withState(dir))
			src := newFakeSource(session(2, false)...)
			s := h.open("s1", src)
			if err := s.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
			s.Stop() // writes the last ack's state, if still pending
			if !h.reported(tt.report) {
				t.Errorf("reports %q, want one with %q", h.reports, tt.report)
			}
			if got := src.resetsSeen(); !slices.Equal(got, []int64{1}) {
				t.Errorf("ResetTo calls %v, want [1]", got)
			}
			checkStored(t, h.fs, "s1", session(2, false))
			if got := readState(t, dir)["s1"]; got.LastAck != 3 {
				t.Errorf("saved %+v, want the bad file replaced with ack 3", got)
			}
		})
	}
}

// Two clients on one checkout stream different sessions side by side; the
// session one of them streams is refused to the other until it closes.
func TestASessionHasOneClient(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	h.open("s1", newFakeSource())

	second := livestream.NewClient(h.cfg)
	defer second.Close()
	other, err := second.Open(t.Context(), "s2", newFakeSource(session(2, false)...))
	if err != nil {
		t.Fatalf("Open of another session on a second client: %v", err)
	}
	if err := other.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	other.Stop()
	if got := readState(t, dir)["s2"]; got.LastAck != 3 {
		t.Errorf("saved s2 = %+v, want ack 3", got)
	}

	lock := filepath.Join(dir, "s1.lock")
	if _, err := second.Open(t.Context(), "s1", newFakeSource()); !errors.Is(err, livestream.ErrSessionLocked) || !strings.Contains(err.Error(), lock) {
		t.Fatalf("Open of s1 on a second client: %v, want ErrSessionLocked naming %s", err, lock)
	}
	if err := second.Claim("s1"); !errors.Is(err, livestream.ErrSessionLocked) {
		t.Fatalf("Claim of s1 on a second client: %v, want ErrSessionLocked", err)
	}
	if err := h.c.Claim("s1"); err != nil {
		t.Fatalf("Claim of s1 by its own client: %v", err)
	}

	h.c.Close()
	s, err := second.Open(t.Context(), "s1", newFakeSource())
	if err != nil {
		t.Fatalf("Open of s1 after the first client closed: %v", err)
	}
	s.Stop()
	if _, err := h.c.Open(t.Context(), "s3", newFakeSource()); err == nil {
		t.Error("Open on a closed client succeeded")
	}
}

// A session ID that is no portable file name (a subagent's has ':'), or is
// long, still gets its own file; ReadSaved finds both by ID.
func TestStateFileNamesArePortable(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	ids := []string{"root:agent:a/b .c", strings.Repeat("x", 300)}
	for i, id := range ids {
		s := h.open(id, newFakeSource(session(i+1, false)...))
		if err := s.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.Stop()
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	saved, err := livestream.ReadSaved(root)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		if got := saved[id]; got.LastAck != int64(i+2) || got.StreamID != h.fs.streamID(id) {
			t.Errorf("ReadSaved[%.20s…] = %+v, want stream %s at ack %d", id, got, h.fs.streamID(id), i+2)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	portable := regexp.MustCompile(`^[A-Za-z0-9%_~-]{1,150}\.(json|lock)$`)
	for _, e := range entries {
		if !portable.MatchString(e.Name()) {
			t.Errorf("state file name %q is not portable", e.Name())
		}
	}
}

// The state file is replaced by rename after every ack: a reader never sees
// a partial file, no temporary file is left, and a failed write leaves the
// old file.
func TestStateWritesAreAtomic(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	livestream.SetSaveEvery(h.c, 0) // a write per ack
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
			data, err := os.ReadFile(filepath.Join(dir, "s1.json"))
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
	if got := readState(t, dir)["s1"]; got.LastAck != 31 {
		t.Fatalf("saved %+v, want ack 31", got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "s1.json" && e.Name() != "s1.lock" {
			t.Errorf("left %s in the state directory", e.Name())
		}
	}

	if runtime.GOOS == windows || os.Geteuid() == 0 {
		t.Skip("directory permissions do not stop writes here")
	}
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
	if got := readState(t, dir)["s1"]; got.LastAck != 31 {
		t.Errorf("saved %+v after a failed write, want the old file with ack 31", got)
	}
}

func TestSessionsHaveTheirOwnStateFiles(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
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
	saved := readState(t, dir)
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
	saved = readState(t, dir)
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
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	finish(t, h.open("s1", newFakeSource(session(3, true)...)))
	oldID := h.fs.streamID("s1")
	h.c.Close()
	e := readState(t, dir)["s1"]
	e.LastAck, e.LastSeq, e.Closed = 4, 5, false
	writeState(t, dir, "s1", e)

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

// A symbolic link planted where the state directory, a session's state
// file or its lock go is refused, and nothing is written through it.
func TestSymlinkedStateIsRefused(t *testing.T) {
	if runtime.GOOS == windows {
		t.Skip("symbolic links need privileges on Windows")
	}
	for _, tt := range []struct {
		name string
		link func(t *testing.T, dir, outside string) // plants the link
	}{
		{"state file", func(t *testing.T, dir, outside string) { symlink(t, outside, filepath.Join(dir, "s1.json")) }},
		{"lock file", func(t *testing.T, dir, outside string) { symlink(t, outside, filepath.Join(dir, "s1.lock")) }},
		{"state directory", func(t *testing.T, dir, outside string) {
			if err := os.Remove(dir); err != nil {
				t.Fatal(err)
			}
			symlink(t, filepath.Dir(outside), dir)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := stateDir(t)
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			outside := filepath.Join(t.TempDir(), "outside")
			tt.link(t, dir, outside)
			h := newHarness(t, withState(dir))
			_, err := h.c.Open(t.Context(), "s1", newFakeSource(session(1, false)...))
			if err == nil || !strings.Contains(err.Error(), "symbolic links are refused") {
				t.Fatalf("Open = %v, want the link refused", err)
			}
			if entries, err := os.ReadDir(filepath.Dir(outside)); err != nil || len(entries) != 0 {
				t.Fatalf("written outside the checkout: %v %v", entries, err)
			}
			// A refused claim keeps no lock, so its lock file names no holder
			// (else the session would read as streamed by this live process).
			if root, err := os.OpenRoot(dir); err == nil {
				defer root.Close()
				if h, ok := livestream.ReadHolder(root, "s1"); ok {
					t.Errorf("the refused claim left a holder record: %+v", h)
				}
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

// A stream saved for another API (or repo) is not resumed: its acks are
// another server's, so the session starts a new stream from seq 1 there and
// that server gets every event. Resuming would send nothing when every
// event was acked by the first server, leaving the second without the
// session at all.
func TestStateForAnotherTargetStartsANewStream(t *testing.T) {
	dir := stateDir(t)
	first := newHarness(t, withState(dir))
	part := session(6, true)[:4]
	sendPart(t, first, part)
	first.c.Close()

	second := newHarness(t, withState(dir))
	src := newFakeSource(part...)
	s := second.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Stop()
	if got := src.resetsSeen(); !slices.Equal(got, []int64{1}) {
		t.Errorf("ResetTo calls %v, want [1]: a new stream from the start", got)
	}
	checkStored(t, second.fs, "s1", part)
	if !second.reported("went to another API or repo") {
		t.Errorf("reports %v: no word of the new target", second.reports)
	}
	if got := readState(t, dir)["s1"]; got.Target != testRepo+" "+second.fs.srv.URL+"/" || got.StreamID == first.fs.streamID("s1") {
		t.Errorf("saved %+v, want a new stream for the second target", got)
	}
}

// The state file names the build that started the stream, whose
// session.open the server has: an upgraded client resuming the stream keeps
// it (it sends no new session.open), and the next new stream saves its own.
func TestStateKeepsTheVersionThatStartedTheStream(t *testing.T) {
	const oldBuild, newBuild = "1.0.0 (aaaaaaaaaaaa)", "2.0.0 (bbbbbbbbbbbb)"
	dir := stateDir(t)
	h := newHarness(t, withState(dir), func(c *livestream.Config) { c.Version = oldBuild })
	all := session(6, true)
	sendPart(t, h, all[:4])
	if got := readState(t, dir)["s1"].Version; got != oldBuild {
		t.Fatalf("saved version %q, want the build that started the stream", got)
	}

	h.cfg.Version = newBuild
	h.restart()
	finish(t, h.open("s1", newFakeSource(all...)))
	if got := readState(t, dir)["s1"]; !got.Closed || got.Version != oldBuild {
		t.Fatalf("saved %+v after the upgraded client resumed and closed it, want version 1.0.0 kept", got)
	}

	sendPart(t, h, all[:2]) // closed: a new stream
	if got := readState(t, dir)["s1"].Version; got != newBuild {
		t.Errorf("saved version %q for the new stream, want the upgraded build's", got)
	}
}

// A state file written before the target was saved resumes as it did.
func TestStateWithoutATargetResumes(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	all := session(6, true)
	sendPart(t, h, all[:4])
	h.c.Close()
	path := filepath.Join(dir, "s1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var e map[string]any
	if err := json.Unmarshal(data, &e); err != nil {
		t.Fatal(err)
	}
	delete(e, "target")
	if data, err = json.Marshal(e); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	h.c = livestream.NewClient(h.cfg)
	src := newFakeSource(all...)
	finish(t, h.open("s1", src))
	if got := src.resetsSeen(); !slices.Equal(got, []int64{5}) {
		t.Errorf("ResetTo calls %v, want [5]: resume after the saved ack", got)
	}
}

// A target lookup that fails at Open is not fatal: the stream resumes as
// before, the POSTs retry the lookup, and the target they find is saved.
func TestTargetLookupFailingAtOpenIsRetried(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	all := session(6, true)
	sendPart(t, h, all[:4])
	h.restart()
	h.creds.targetFails = 1
	src := newFakeSource(all...)
	finish(t, h.open("s1", src))
	if got := src.resetsSeen(); !slices.Equal(got, []int64{5}) {
		t.Errorf("ResetTo calls %v, want [5]: resume after the saved ack", got)
	}
	checkStored(t, h.fs, "s1", all)
	if got := readState(t, dir)["s1"]; got.Target != testRepo+" "+h.fs.srv.URL+"/" {
		t.Errorf("saved target %q, want the one the POSTs found", got.Target)
	}
}

// A wrong_cell refresh moves the stream to the repo's new target, and the
// saved stream follows it: a restart resumes there instead of starting over.
func TestSavedTargetFollowsAWrongCellRefresh(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	h.creds.repoID, h.creds.freshRepoID = "moved-repo", testRepo
	all := session(6, true)
	sendPart(t, h, all[:4])
	if got := readState(t, dir)["s1"]; got.Target != testRepo+" "+h.fs.srv.URL+"/" {
		t.Fatalf("saved target %q after the refresh, want the repo's new one", got.Target)
	}
	h.restart()
	src := newFakeSource(all...)
	finish(t, h.open("s1", src))
	if got := src.resetsSeen(); !slices.Equal(got, []int64{5}) {
		t.Errorf("ResetTo calls %v, want [5]: resume on the new target, not a new stream", got)
	}
	checkStored(t, h.fs, "s1", all)
}

// A busy session's acks write the state file before the interval is over
// once the event bytes they acked since the last write reach saveBytes, so a
// crash leaves at most that much to resend, however long the interval.
func TestAckStateWritesFollowBytes(t *testing.T) {
	const (
		size  = 100 << 10
		limit = 250 << 10 // three events' bodies reach it, two do not
	)
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	livestream.SetSaveEvery(h.c, time.Hour)
	livestream.SetSaveBytes(h.c, limit)
	all := []livestream.Event{openEvent()}
	src := newFakeSource(all...)
	s := h.open("s1", src)
	for n := 2; n <= 10; n++ { // one ack per event
		e := bigEvent(n, size)
		all = append(all, e)
		src.add(e)
		if err := s.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Written after seqs 4, 7 and 10 (the open event is small).
		want := int64(1 + (n-1)/3*3)
		if want == 1 {
			want = 0 // only the new stream's write so far
		}
		if got := readState(t, dir)["s1"].LastAck; got != want {
			t.Fatalf("after seq %d the file holds ack %d, want %d", n, got, want)
		}
	}
	// The new stream's write and one per three big events.
	if n := livestream.StateWrites(h.c); n != 4 {
		t.Errorf("%d state writes, want 4", n)
	}
	s.Stop()
	checkStored(t, h.fs, "s1", all)
}

// Acks in quick succession write the state file once per interval, not once
// each: the latest ack when the interval is over, and at once when the
// stream stops. A process that dies between writes leaves an older ack: the
// next run resends the events after it, which the server drops as
// duplicates, so nothing is lost or stored twice.
func TestAckStateWritesAreCoalesced(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	livestream.SetSaveEvery(h.c, 300*time.Millisecond)
	all := session(40, true)
	src := newFakeSource(all[0])
	s := h.open("s1", src)
	for _, e := range all[1:21] {
		src.add(e)
		if err := s.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// 20 acks within the interval: the new stream's write, and perhaps one
	// for an ack (the interval may have passed under -race).
	if n := livestream.StateWrites(h.c); n > 3 {
		t.Errorf("%d state writes for a new stream and 20 acks, want them coalesced", n)
	}
	eventually(t, "the latest ack written after the interval", func() bool { return readState(t, dir)["s1"].LastAck == 21 })

	// The process dies with an older ack in the file than the server has.
	src.add(all[21])
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	stale := readState(t, dir)["s1"]
	if stale.LastAck > 22 {
		t.Fatalf("saved %+v, want an ack no later than 22", stale)
	}
	s.Stop()
	if got := readState(t, dir)["s1"]; got.LastAck != 22 {
		t.Errorf("saved %+v after Stop, want the last ack, 22", got)
	}
	h.c.Close()
	stale.LastSeq, stale.LastAck = 12, 12 // as if killed before writing later acks
	writeState(t, dir, "s1", stale)

	h.restart()
	src = newFakeSource(all...)
	finish(t, h.open("s1", src))
	if got := src.resetsSeen(); !slices.Equal(got, []int64{13}) {
		t.Errorf("ResetTo calls %v, want [13]: resume after the saved ack", got)
	}
	checkStored(t, h.fs, "s1", all)
	if got := readState(t, dir)["s1"]; !got.Closed || got.LastAck != int64(len(all)) {
		t.Errorf("saved %+v after session.close, want closed at ack %d", got, len(all))
	}
}

// positionedSource is a fakeSource that tells its position (Positioner).
type positionedSource struct {
	*fakeSource

	pos atomic.Int64
}

func (p *positionedSource) Position() int64 { return p.pos.Load() }

// The state saves how far into its input the acked events cover: the last
// acked event's Pos, or, the source having had nothing more after it, the
// source's Position (input past the last event, which produced none); a
// resume carries it on, and the acked session.close's Pos ends it.
func TestStateSavesTheSourcePosition(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	all := session(4, true) // open, 4 records, close
	for i := range all {
		all[i].Pos = int64(100 * i)
	}
	src := &positionedSource{fakeSource: newFakeSource(all[:3]...)}
	src.pos.Store(250) // read past the second record: a line with no event
	s := h.open("s1", src)
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.Stop()
	if got := readState(t, dir)["s1"]; got.LastAck != 3 || got.SourcePos != 250 {
		t.Fatalf("saved %+v, want ack 3 at source position 250 (past its last event)", got)
	}
	if saved, err := livestream.ReadSaved(openRoot(t, dir)); err != nil || saved["s1"].SourcePos != 250 {
		t.Errorf("ReadSaved = %+v, %v; want SourcePos 250", saved["s1"], err)
	}

	h.restart()
	resumed := &positionedSource{fakeSource: newFakeSource(all...)}
	resumed.pos.Store(250) // where rereading up to the saved ack leaves it
	finish(t, h.open("s1", resumed))
	if got := readState(t, dir)["s1"]; !got.Closed || got.SourcePos != 500 {
		t.Errorf("saved %+v after the resumed stream's close, want closed at source position 500", got)
	}
}

// A stream that has nothing acked saves its source position as 0, told:
// the server has none of the input. A file written before the position was
// saved doesn't tell it.
func TestStateTellsANewStreamsSourcePosition(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	h.fs.script("s1", fault{status: 503})
	src := &positionedSource{fakeSource: newFakeSource(session(2, false)...)}
	src.pos.Store(250)
	s := h.open("s1", src)
	defer s.Stop()
	saved, err := livestream.ReadSaved(openRoot(t, dir))
	if got := saved["s1"]; err != nil || !got.SourcePosKnown || got.SourcePos != 0 || got.LastAck != 0 {
		t.Fatalf("ReadSaved = %+v, %v; want SourcePos 0, known, nothing acked", got, err)
	}

	old := `{"sessionId":"s2","streamId":"01M6RDTW2WN493HWHRB3QPXHW4","lastSeq":3,"lastAck":3,"format":"f","closed":false}`
	if err := os.WriteFile(filepath.Join(dir, "s2.json"), []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	saved, err = livestream.ReadSaved(openRoot(t, dir))
	if got := saved["s2"]; err != nil || got.SourcePosKnown || got.LastAck != 3 {
		t.Errorf("ReadSaved = %+v, %v; want an earlier build's state, its position not known", got, err)
	}
}

// A session_closed covering this run's session.close (its ack lost) saves
// the stream closed at the close's source position, as its ack would have.
func TestSessionClosedSavesTheClosePosition(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	h.fs.script("s1", fault{status: 409, body: `{"ack":4,"code":"session_closed"}`})
	all := session(2, true) // open, 2 records, close
	for i := range all {
		all[i].Pos = int64(100 * i)
	}
	if err := waitDone(t, h.open("s1", newFakeSource(all...))); err != nil {
		t.Fatalf("stream ended with %v, want finished", err)
	}
	if got := readState(t, dir)["s1"]; !got.Closed || got.SourcePos != 300 {
		t.Errorf("saved %+v, want closed at source position 300 (the close's)", got)
	}
}

// openRoot opens dir as an os.Root, closed with the test.
func openRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

func TestClaudeMigrationResumesAfterInterruption(t *testing.T) {
	dir := stateDir(t)
	h := newHarness(t, withState(dir))
	events := session(6, false)
	run := func(format string, n int) string {
		src := newFakeSource(events[:n]...)
		src.format = format
		stream := h.open("s1", src)
		if err := stream.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		stream.Stop()
		checkStored(t, h.fs, "s1", events[:n])
		return h.fs.streamID("s1")
	}
	old := run("claude/2", 4)
	h.restart()
	before := len(h.fs.postsOfS1())
	migrated := run("claude/3", 2)
	if n := h.fs.postedEvents(before); n != 2 {
		t.Fatalf("migration posted %d events, want the first two", n)
	}
	before = len(h.fs.postsOfS1())
	h.restart()
	resumed := run("claude/3", 6)
	if n := h.fs.postedEvents(before); n != 4 {
		t.Fatalf("resume posted %d events, want only four unacknowledged events", n)
	}
	h.restart()
	before = len(h.fs.postsOfS1())
	if id := run("claude/3", 6); id != resumed || h.fs.postedEvents(before) != 0 {
		t.Fatal("unchanged transcript restarted or replayed after migration")
	}
	if migrated == old || resumed != migrated {
		t.Fatalf("expected a single migration, got %s -> %s -> %s", old, migrated, resumed)
	}
}

type compatibleSource struct{ *fakeSource }

func (s compatibleSource) ResumeFormat(saved string) {
	if saved == "old" {
		s.format = saved
	}
}

func TestOpenResumesWithPreviousAdapter(t *testing.T) {
	h := newHarness(t, withState(stateDir(t)))
	events := session(6, false)
	run := func(format string, n int) string {
		src := newFakeSource(events[:n]...)
		src.format = format
		stream := h.open("s1", compatibleSource{src})
		if err := stream.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		stream.Stop()
		checkStored(t, h.fs, "s1", events[:n])
		return h.fs.streamID("s1")
	}
	old := run("old", 4)
	for _, want := range []int{2, 0} {
		h.restart()
		before := len(h.fs.postsOfS1())
		if run("current", 6) != old || h.fs.postedEvents(before) != want {
			t.Fatal("compatible resume restarted or replayed acknowledged events")
		}
	}
}
