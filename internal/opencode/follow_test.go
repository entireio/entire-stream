package opencode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// fakeSession records what the agent package asks of one started session.
// endedFlushedStopped is the calls of a session ended and flushed, then
// stopped.
const endedFlushedStopped = "ended,flush,stop"

type fakeSession struct {
	mu      sync.Mutex
	changed int
	calls   []string // "ended", "flush", "stop", in order
}

func (s *fakeSession) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *fakeSession) Ended()   { s.record("ended") }
func (s *fakeSession) Stop()    { s.record("stop") }

func (s *fakeSession) Flush(ctx context.Context) error {
	s.record("flush")
	return ctx.Err()
}

func (s *fakeSession) record(call string) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
}

func (s *fakeSession) log() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, ",")
}

// fakeStarter records every Start.
type fakeStarter struct {
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &fakeSession{}
	f.starts = append(f.starts, t)
	f.sessions = append(f.sessions, s)
	return s, nil
}

func (f *fakeStarter) started() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for _, t := range f.starts {
		ids = append(ids, t.SessionID)
	}
	return ids
}

// transcript is the transcript st started for stream, if any.
func (f *fakeStarter) transcript(stream string) (sessionsource.Transcript, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, tr := range f.starts {
		if tr.SessionID == stream {
			return tr, true
		}
	}
	return sessionsource.Transcript{}, false
}

// fakeOpenCode is an opencode data folder and a fake opencode of one
// version. It answers --version, and takes only that version's commands:
// OpenCode 1's `session list --format json` and `export <id>`, or OpenCode
// 2's `session list --standalone --format json --max-count N` and `session
// export --standalone <id>` (a run without --standalone would use the
// background service: it fails). It prints list.json for the list and
// export-<id>.json for an export, from its folder; with a file fail there,
// the next export fails (and removes it).
type fakeOpenCode struct {
	cfg     Config
	folder  string
	reports *syncLines
	busy    atomic.Bool // Follow is in a look (followWith's busy)
}

// openCodeVersions are the versions each fake-opencode test runs against.
var openCodeVersions = []string{"1.18.33", "2.2.6"}

// settleExecutable runs the script just written at bin until it starts.
// On Linux a parallel test's fork can still hold bin open for writing
// (inherited before exec closes it), and exec then fails with "text file
// busy" (ETXTBSY) for a moment; every later run of bin would race the same
// way, so the first one waits it out here.
func settleExecutable(t *testing.T, bin string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := exec.CommandContext(t.Context(), bin, "--version").Run()
		if !errors.Is(err, syscall.ETXTBSY) {
			return // started (its exit status doesn't matter here)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s stayed busy: %v", bin, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func newFakeOpenCode(t *testing.T, version string) *fakeOpenCode {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fake opencode is a shell script")
	}
	base := t.TempDir()
	folder := filepath.Join(base, "fake")
	data := filepath.Join(base, "data", "opencode")
	for _, d := range []string{folder, data} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	bin := filepath.Join(base, "opencode")
	script := `#!/bin/sh
D='` + folder + `'
V='` + version + `'
export_session() {
	printf '%s\n' "$1" >> "$D/exported"
	if [ -f "$D/fail" ]; then rm -f "$D/fail"; echo "Error: database is locked" >&2; exit 1; fi
	cat "$D/export-$1.json"
}
case "$V:$*" in
*:--version) echo "$V";;
1.*:"session list --format json") [ -f "$D/list.json" ] && cat "$D/list.json"; exit 0;;
1.*:"export "*) export_session "$2";;
2.*:"session list --standalone --format json --max-count "*) if [ -f "$D/list.json" ]; then cat "$D/list.json"; else echo '[]'; fi;;
2.*:"session export --standalone "*) export_session "$4";;
*) echo "Error: unexpected $*" >&2; exit 2;;
esac
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	settleExecutable(t, bin)
	repo, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	o := &fakeOpenCode{folder: folder, reports: &syncLines{}}
	// The version as DetectVersion reads it (TestDetectVersion).
	v := Version{V1: strings.HasPrefix(version, "1."), Raw: "v" + version}
	o.cfg = Config{Repo: repo, Bin: bin, Version: v, DataDir: data, Report: o.reports.add, FinalFlush: time.Second}
	o.touch(t)
	return o
}

// sessions makes OpenCode list these sessions (id, directory pairs).
func (o *fakeOpenCode) sessions(t *testing.T, pairs ...string) {
	t.Helper()
	var entries []string
	for i := 0; i+1 < len(pairs); i += 2 {
		entries = append(entries, `{"id":"`+pairs[i]+`","title":"t","updated":`+strconv.Itoa(1000+i)+`,"created":1,"projectId":"p","directory":"`+pairs[i+1]+`"}`)
	}
	o.write(t, "list.json", "[\n"+strings.Join(entries, ",\n")+"\n]\n")
}

// exports makes the export of testID print the fixture file.
func (o *fakeOpenCode) exports(t *testing.T, file string) {
	t.Helper()
	o.write(t, "export-"+testID+".json", string(fixture(t, file)))
}

func (o *fakeOpenCode) write(t *testing.T, name, content string) {
	t.Helper()
	// Atomically: opencode may read it meanwhile.
	tmp := filepath.Join(o.folder, name+".tmp")
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(o.folder, name)); err != nil {
		t.Fatal(err)
	}
}

// touch changes the database, as OpenCode writing a message does.
func (o *fakeOpenCode) touch(t *testing.T) {
	t.Helper()
	f, err := os.OpenFile(o.cfg.database()+"-wal", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("x"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
}

// exportsOf is how many times opencode exported session id.
func (o *fakeOpenCode) exportsOf(id string) int {
	b, err := os.ReadFile(filepath.Join(o.folder, "exported"))
	if err != nil {
		return 0
	}
	n := 0
	for _, line := range strings.Split(string(b), "\n") {
		if line == id {
			n++
		}
	}
	return n
}

// exportsAs makes exporting session id print export.
func (o *fakeOpenCode) exportsAs(t *testing.T, id, export string) {
	t.Helper()
	o.write(t, "export-"+id+".json", export)
}

type syncLines struct {
	mu    sync.Mutex
	lines []string
}

func (s *syncLines) add(l string) { s.mu.Lock(); s.lines = append(s.lines, l); s.mu.Unlock() }

func (s *syncLines) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.lines, "\n")
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// follow runs Follow until end is closed (stop) or ctx ends. It returns
// once Follow's first look is done (it waits for a session or started
// one): a change the test makes while that look's opencode runs would be
// taken for the run's own (follow-up 106).
func follow(t *testing.T, o *fakeOpenCode, s Session, st Starter) (end chan struct{}, done chan error) {
	t.Helper()
	end, done = make(chan struct{}), make(chan error, 1)
	go func() { done <- Follow(t.Context(), o.cfg, s, st, end) }()
	waitFor(t, "Follow's first look", func() bool {
		r := o.reports.String()
		return strings.Contains(r, "Waiting for") || strings.Contains(r, "Streaming OpenCode session") || strings.Contains(r, NotStreaming)
	})
	return end, done
}

func finished(t *testing.T, done chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Follow did not return")
	}
}

// A new session is the one OpenCode lists after the launch that runs in the
// launch folder: it is streamed from the log, with what each change of the
// database exported; one new elsewhere is skipped, said once. When end is
// closed, a last export runs and the session is ended and flushed.
func TestFollowFindsTheNewSession(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, version)
			sub := filepath.Join(o.cfg.Repo, "sub")
			o.sessions(t, "ses_old", o.cfg.Repo)
			s, err := Expect(t.Context(), o.cfg, o.cfg.Repo)
			if err != nil {
				t.Fatal(err)
			}
			st := &fakeStarter{}
			end, done := follow(t, o, s, st)

			o.exports(t, "v1_1.json")
			o.sessions(t, "ses_old", o.cfg.Repo, "ses_elsewhere", sub, testID, o.cfg.Repo)
			o.touch(t)
			waitFor(t, "the new session's stream", func() bool { return len(st.started()) == 1 })
			if got := st.started(); got[0] != testID {
				t.Fatalf("started %v, want %s", got, testID)
			}
			waitFor(t, "its first export", func() bool { return testLogSize(o.cfg) > 0 })

			o.exports(t, "v1_3.json") // the last changes, written as opencode exits
			close(end)
			finished(t, done)
			if got, want := fold(t, readLog(t, o.cfg.Repo, testID)), wantFold(t, fixture(t, "v1_3.json")); !bytes.Equal(got, want) {
				t.Fatalf("the log folds to\n%s\nwant (the last export)\n%s", got, want)
			}
			if got := st.sessions[0].log(); !strings.HasPrefix(got, "ended,flush") {
				t.Errorf("session calls %q, want it ended and flushed", got)
			}
			tr := st.starts[0]
			// Tagged: a stream an earlier build recorded (no subagent.spawned
			// events, so numbered otherwise) starts again once from seq 1.
			if tr.Agent != AgentName || tr.CWD != o.cfg.Repo || tr.RewritesInPlace || tr.FormatTag != formatSubagents {
				t.Errorf("transcript %+v", tr)
			}
			if r := o.reports.String(); strings.Count(r, "Skipping new OpenCode session ses_elsewhere") != 1 {
				t.Errorf("the session elsewhere is not reported once:\n%s", r)
			}
		})
	}
}

// The database watched is the one Config names (OPENCODE_DB's, or a
// release channel's), in a folder of its own: a change to it alone finds
// and streams the session.
func TestFollowWatchesTheDatabaseNamed(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.cfg.Database = filepath.Join(t.TempDir(), "elsewhere", "opencode-dev.db")
	if err := os.MkdirAll(filepath.Dir(o.cfg.Database), 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := Expect(t.Context(), o.cfg, o.cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	st := &fakeStarter{}
	end, done := follow(t, o, s, st)
	o.exports(t, "v1_1.json")
	o.sessions(t, testID, o.cfg.Repo)
	o.touch(t)
	waitFor(t, "the new session's stream", func() bool { return len(st.started()) == 1 })
	waitFor(t, "its first export", func() bool { return testLogSize(o.cfg) > 0 })
	close(end)
	finished(t, done)
}

// Two new sessions in the launch folder at once: neither is streamed, and
// the report says why.
func TestFollowRefusesTwoNewSessions(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, version)
			s, err := Expect(t.Context(), o.cfg, o.cfg.Repo)
			if err != nil {
				t.Fatal(err)
			}
			st := &fakeStarter{}
			end, done := follow(t, o, s, st)
			o.sessions(t, "ses_a", o.cfg.Repo, "ses_b", o.cfg.Repo)
			o.touch(t)
			waitFor(t, "the refusal", func() bool { return strings.Contains(o.reports.String(), "appeared together") })
			close(end)
			finished(t, done)
			if got := st.started(); got != nil {
				t.Fatalf("started %v", got)
			}
			if r := o.reports.String(); !strings.Contains(r, NotStreaming+": ses_a and ses_b appeared together") {
				t.Errorf("reports:\n%s", r)
			}
		})
	}
}

// An export that fails is reported and run again on the next change of the
// database; nothing is written for it, and List marks the session until an
// export works.
func TestFollowRetriesAFailedExport(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, version)
			o.sessions(t, testID, o.cfg.Repo)
			o.exports(t, "v1_2.json")
			o.write(t, "fail", "")
			s, err := Locate(t.Context(), o.cfg, testID)
			if err != nil {
				t.Fatal(err)
			}
			st := &fakeStarter{}
			end, done := follow(t, o, s, st)
			waitFor(t, "the failure's report", func() bool { return strings.Contains(o.reports.String(), "Cannot export OpenCode session "+testID) })
			if !strings.Contains(o.reports.String(), "database is locked") {
				t.Errorf("the report does not say why:\n%s", o.reports.String())
			}
			if n := testLogSize(o.cfg); n != 0 {
				t.Fatalf("the failed export wrote %d bytes", n)
			}
			// The failure is reported before the log is marked.
			waitFor(t, "the mark", func() bool {
				l, err := List(o.cfg.Repo)
				return err == nil && len(l) == 1 && l[0].ExportFailed
			})
			// A touch inside the wait: one taken by the look's own
			// fingerprint is followed by another (the fake removed fail).
			waitFor(t, "the retry", func() bool { o.touch(t); return testLogSize(o.cfg) > 0 })
			waitFor(t, "the mark's removal", func() bool {
				l, err := List(o.cfg.Repo)
				return err == nil && len(l) == 1 && !l[0].ExportFailed
			})
			close(end)
			finished(t, done)
			if got, want := fold(t, readLog(t, o.cfg.Repo, testID)), wantFold(t, fixture(t, "v1_2.json")); !bytes.Equal(got, want) {
				t.Fatalf("the log folds to\n%s\nwant\n%s", got, want)
			}
		})
	}
}

// A write that lands while an export runs, after the session went quiet (an
// export that changes nothing), is taken for opencode's own touch; the
// confirming export catches it without waiting for the session's next
// change.
func TestFollowConfirmsAQuietExport(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, version)
			o.sessions(t, testID, o.cfg.Repo)
			o.exports(t, "v1_1.json")
			update(t, o.cfg.Repo, testID, fixture(t, "v1_1.json")) // streamed before: nothing new
			// While it runs, this export's session gains a message (swap)
			// and the database changes, after the export read it.
			script, err := os.ReadFile(o.cfg.Bin)
			if err != nil {
				t.Fatal(err)
			}
			wal := filepath.Join(o.cfg.DataDir, "opencode.db-wal")
			swap := `if [ -f "$D/swap" ]; then mv "$D/swap" "$D/export-$1.json"; printf x >> '` + wal + `'; fi` + "\n"
			script = bytes.Replace(script, []byte(`	cat "$D/export-$1.json"`+"\n"), []byte(`	cat "$D/export-$1.json"`+"\n\t"+swap), 1)
			if err := os.WriteFile(o.cfg.Bin, script, 0o700); err != nil {
				t.Fatal(err)
			}
			settleExecutable(t, o.cfg.Bin)
			o.write(t, "swap", string(fixture(t, "v1_2.json")))
			s, err := Locate(t.Context(), o.cfg, testID)
			if err != nil {
				t.Fatal(err)
			}
			st := &fakeStarter{}
			end, done := follow(t, o, s, st)
			waitFor(t, "the write made during the quiet export", func() bool {
				return bytes.Equal(fold(t, readLog(t, o.cfg.Repo, testID)), wantFold(t, fixture(t, "v1_2.json")))
			})
			close(end)
			finished(t, done)
		})
	}
}

// testLogSize is the size of testID's log, 0 when there is none.
func testLogSize(cfg Config) int64 {
	info, err := os.Lstat(logPath(cfg, testID))
	if err != nil || !info.Mode().IsRegular() {
		return 0
	}
	return info.Size()
}

// logAtStart is a fakeStarter that notes the root log's size as each
// stream starts.
type logAtStart struct {
	fakeStarter

	cfg   Config
	mu    sync.Mutex
	sizes []int64
}

func (s *logAtStart) Start(ctx context.Context, tr sessionsource.Transcript) (sessionsource.Session, error) {
	s.mu.Lock()
	s.sizes = append(s.sizes, testLogSize(s.cfg))
	s.mu.Unlock()
	return s.fakeStarter.Start(ctx, tr)
}

func (s *logAtStart) first() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.sizes) == 0 {
		return -1
	}
	return s.sizes[0]
}

// A session the caller claimed (attach) is exported into its log before
// its stream starts, so the stream's first content, and a Flush right
// after Start (attach's "streaming"), is the conversation so far, not
// session.open alone. That export is the one the first look takes: the
// stream is woken, and the log holds the export once. Unclaimed, the
// stream starts first, on an empty log.
func TestFollowStartsAClaimedSessionWithItsLog(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		for _, claimed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/claimed=%v", version, claimed), func(t *testing.T) {
				t.Parallel()
				o := newFakeOpenCode(t, version)
				o.cfg.Claimed = claimed
				o.sessions(t, testID, o.cfg.Repo)
				o.exports(t, "v1_2.json")
				s, err := Locate(t.Context(), o.cfg, testID)
				if err != nil {
					t.Fatal(err)
				}
				st := &logAtStart{cfg: o.cfg}
				end, done := follow(t, o, s, st)
				waitFor(t, "its stream", func() bool { return len(st.started()) == 1 })
				switch size := st.first(); {
				case claimed && size <= 0:
					t.Fatalf("the log held %d bytes as the stream started, want the conversation", size)
				case !claimed && size != 0:
					t.Fatalf("the log held %d bytes as the stream started, want none (unclaimed)", size)
				}
				waitFor(t, "the stream woken", func() bool {
					st.fakeStarter.mu.Lock()
					defer st.fakeStarter.mu.Unlock()
					sess := st.sessions[0]
					sess.mu.Lock()
					defer sess.mu.Unlock()
					return sess.changed > 0
				})
				close(end)
				finished(t, done)
				if got, want := fold(t, readLog(t, o.cfg.Repo, testID)), wantFold(t, fixture(t, "v1_2.json")); !bytes.Equal(got, want) {
					t.Fatalf("the log folds to\n%s\nwant\n%s", got, want)
				}
				if r := o.reports.String(); strings.Contains(r, "Cannot export") {
					t.Fatalf("reports:\n%s", r)
				}
			})
		}
	}
}

// Claimed applies to a session given by ID only: one Follow discovers (a
// launch's new session, not claimed until its stream opens) starts its
// stream first, on an empty log, even with Claimed set.
func TestFollowDoesNotPrefillADiscoveredSession(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.cfg.Claimed = true
	s, err := Expect(t.Context(), o.cfg, o.cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	st := &logAtStart{cfg: o.cfg}
	end, done := follow(t, o, s, st)
	o.exports(t, "v1_1.json")
	o.sessions(t, testID, o.cfg.Repo)
	o.touch(t)
	waitFor(t, "the new session's stream", func() bool { return len(st.started()) == 1 })
	if size := st.first(); size != 0 {
		t.Fatalf("the log held %d bytes as the stream started, want none (discovered)", size)
	}
	close(end)
	finished(t, done)
}
