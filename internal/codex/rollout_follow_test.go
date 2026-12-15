package codex

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// An item-path rollout after its session_meta line: one turn with a user
// item, an agent message, a command and the usage snapshots closing its
// calls, then a second turn on another model.
const rolloutTurns = `{"timestamp":"2030-01-02T03:04:06.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}
{"timestamp":"2030-01-02T03:04:06.000Z","type":"turn_context","payload":{"turn_id":"t1","model":"model-1"}}
{"timestamp":"2030-01-02T03:04:07.000Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"list the files"}]}}
{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"list the files"}]}}}
{"timestamp":"2030-01-02T03:04:08.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"AgentMessage","id":"m1","content":[{"type":"Text","text":"Listing."}]}}}
{"timestamp":"2030-01-02T03:04:09.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"CommandExecution","id":"e1","command":["/bin/bash","-lc","ls"],"cwd":"file:///work/repo","status":"completed","aggregated_output":"a.txt\n","exit_code":0}}}
{"timestamp":"2030-01-02T03:04:10.000Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":100,"cached_input_tokens":60,"output_tokens":10,"reasoning_output_tokens":4}}}}
{"timestamp":"2030-01-02T03:04:11.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"AgentMessage","id":"m2","content":[{"type":"Text","text":"Done."}]}}}
{"timestamp":"2030-01-02T03:04:12.000Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":250,"cached_input_tokens":160,"output_tokens":15,"reasoning_output_tokens":4}}}}
{"timestamp":"2030-01-02T03:04:13.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}
{"timestamp":"2030-01-02T03:05:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t2"}}
{"timestamp":"2030-01-02T03:05:00.000Z","type":"turn_context","payload":{"turn_id":"t2","model":"model-2"}}
{"timestamp":"2030-01-02T03:05:01.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t2","item":{"type":"UserMessage","id":"u2","content":[{"type":"text","text":"thanks"}]}}}
{"timestamp":"2030-01-02T03:05:02.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t2","item":{"type":"AgentMessage","id":"m3","content":[{"type":"Text","text":"Welcome."}]}}}
{"timestamp":"2030-01-02T03:05:03.000Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":300,"cached_input_tokens":200,"output_tokens":20,"reasoning_output_tokens":4}}}}
`

// A first turn without a user item, then a second turn: the rollout is
// decided not to take the item path.
const rolloutNotItems = `{"timestamp":"t","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}
{"timestamp":"t","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}}
{"timestamp":"t","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}
{"timestamp":"t","type":"event_msg","payload":{"type":"task_started","turn_id":"t2"}}
`

const (
	reportWaiting   = "waiting for the session's first prompt"
	reportNotFormat = "this session's file isn't in a format the stream can follow"
	reportRemoved   = "was removed or renamed"
)

// rolloutFollowing is a FollowRollout running on a rollout in a temp Codex
// home.
type rolloutFollowing struct {
	cfg     Config
	r       Rollout
	starter *fakeStarter
	reports *reports
	cancel  context.CancelFunc
	done    chan error
}

// followRollout writes content as rolloutID's rollout and follows it.
func followRollout(t *testing.T, content string) *rolloutFollowing {
	t.Helper()
	cfg := rolloutConfig(t)
	rep := &reports{}
	cfg.Report = rep.report
	// A few days ago: a resumed session's continuations are saved today.
	path := writeRollout(t, cfg, dayFolder(time.Now().AddDate(0, 0, -3)), rolloutName(rolloutID), content)
	r := Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}
	ctx, cancel := context.WithCancel(t.Context())
	f := &rolloutFollowing{cfg: cfg, r: r, starter: &fakeStarter{}, reports: rep, cancel: cancel, done: make(chan error, 1)}
	go func() { f.done <- FollowRollout(ctx, cfg, r, f.starter) }()
	t.Cleanup(func() {
		cancel()
		if err := <-f.done; err != nil && !errors.Is(err, sessionsource.ErrTranscriptGone) { // the tests that remove it check it
			t.Errorf("FollowRollout = %v", err)
		}
	})
	return f
}

func (f *rolloutFollowing) append(t *testing.T, s string) {
	t.Helper()
	file, err := os.OpenFile(f.r.Path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(s)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
}

// returned waits for FollowRollout's result.
func (f *rolloutFollowing) returned(t *testing.T) error {
	t.Helper()
	var err error
	waitFor(t, "FollowRollout to return", func() bool {
		select {
		case err = <-f.done:
			f.done <- err // for the cleanup
			return true
		default:
			return false
		}
	})
	return err
}

func TestFollowRolloutWaitsForTheFirstPrompt(t *testing.T) {
	t.Parallel()
	meta := metaLine("", "")
	f := followRollout(t, meta)
	waitFor(t, "the waiting report", func() bool { return f.reports.count(reportWaiting) == 1 })
	// A turn without its user item yet is still undecided.
	lines := strings.SplitAfter(rolloutTurns, "\n")
	f.append(t, lines[0]+lines[1]+lines[2])
	time.Sleep(2 * trigger.DefaultDebounce) // its writes are seen
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams before the first prompt, want 0", n)
	}
	f.append(t, lines[3])
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	tr, _ := f.starter.first()
	if tr.SessionID != rolloutID || tr.Agent != AgentName || tr.CWD != f.cfg.Repo || tr.FormatTag != formatRollout || tr.Edits == nil || tr.NewAdapter == nil || tr.Open == nil {
		t.Fatalf("transcript = %+v", tr)
	}
	if _, ok := tr.NewAdapter().(*transcript.CodexRolloutAdapter); !ok {
		t.Fatalf("adapter = %T, want *transcript.CodexRolloutAdapter", tr.NewAdapter())
	}
	if n := f.reports.count(reportWaiting); n != 1 {
		t.Fatalf("reported waiting %d times, want once", n)
	}
}

func TestFollowRolloutRefusesOtherFormats(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", ""))
	waitFor(t, "the waiting report", func() bool { return f.reports.count(reportWaiting) == 1 })
	f.append(t, rolloutNotItems)
	if err := f.returned(t); err == nil || !strings.Contains(err.Error(), reportNotFormat) {
		t.Fatalf("FollowRollout = %v, want the format refused", err)
	}
	<-f.done      //nolint:errcheck // seen by returned
	f.done <- nil // the error was expected: the cleanup must not see it
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams, want 0", n)
	}
}

// Appended a line at a time, the started transcript folds to what Convert
// writes for the final file.
func TestFollowRolloutLiveEqualsStored(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", ""))
	lines := strings.SplitAfter(rolloutTurns, "\n")
	lines = lines[:len(lines)-1]
	for _, l := range lines {
		f.append(t, l)
	}
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	_, sess := f.starter.first()
	waitFor(t, "a change notification", func() bool { return sess.changes() > 0 })
	foldMatchesConvert(t, f.streamed(t))
}

// A rollout Codex saved (the committed fixture), appended a line at a
// time, streams byte for byte and folds to what Convert writes for it.
func TestFollowRolloutFixture(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(filepath.Join("testdata", "rollout.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.SplitAfter(string(data), "\n")
	f := followRollout(t, lines[0])
	for _, l := range lines[1:] {
		f.append(t, l)
	}
	waitFor(t, "the whole file streamed", func() bool { return f.starter.count() == 1 && string(f.streamed(t)) == string(data) })
	foldMatchesConvert(t, f.streamed(t), "01a17007-c0d9-7a43-8169-95508490e067", "01a17007-df02-7701-8114-95c16a27dfa8")
}

// Ctrl-C stops the stream without ending it.
func TestFollowRolloutStopsOnCancel(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	f.cancel()
	if err := f.returned(t); err != nil {
		t.Fatalf("FollowRollout = %v, want nil", err)
	}
	if _, sess := f.starter.first(); sess.log() != callsStopped {
		t.Fatalf("session calls = %q, want %q", sess.log(), callsStopped)
	}
}

// A rollout removed or renamed (Codex compresses inactive ones) while
// followed is reported once, and the follow stops with ErrTranscriptGone
// (the run then says why it ended, as for Pi), leaving the stream open.
func TestFollowRolloutStopsWhenRemoved(t *testing.T) {
	t.Parallel()
	for name, gone := range map[string]func(string) error{
		"removed": os.Remove,
		"renamed": func(p string) error { return os.Rename(p, filepath.Join(filepath.Dir(p), "moved.jsonl")) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := followRollout(t, metaLine("", "")+rolloutTurns)
			waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
			if err := gone(f.r.Path); err != nil {
				t.Fatal(err)
			}
			if err := f.returned(t); !errors.Is(err, sessionsource.ErrTranscriptGone) {
				t.Fatalf("FollowRollout = %v, want ErrTranscriptGone", err)
			}
			if n := f.reports.count(reportRemoved); n != 1 {
				t.Fatalf("reported it %d times, want once: %q", n, f.reports.all())
			}
			if _, sess := f.starter.first(); sess.log() != callsStopped {
				t.Fatalf("session calls = %q, want %q", sess.log(), callsStopped)
			}
		})
	}
}

// Before the stream starts, the Events of a burst of writes (trigger
// debounces them) are one reaction, and each decision reads only what was
// appended since the last: the file isn't reread on every write of a long
// first turn. The follower is driven directly, so no clock or sleep is
// involved.
func TestFollowRolloutDecidesOnWhatIsNew(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, ""))
	st := &fakeStarter{}
	r := Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}
	chain, err := openChain(cfg, r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(chain.close)
	f := &rolloutFollower{ctx: t.Context(), cfg: cfg, starter: st, r: r,
		dir: filepath.Dir(path), day: "2030/01/02", name: filepath.Base(path), chain: chain,
		decider: transcript.NewCodexItemRolloutDecider(), pending: map[string]int{}, judged: map[string]bool{}, reported: map[string]bool{}}
	t.Cleanup(f.stopAll)
	write := trigger.Event{Folder: &trigger.Folder{Home: cfg.CodexHome, Path: []string{"sessions", "2030", "01", "02"}}, Name: filepath.Base(path)}
	for range 100 {
		f.note(write)
	}
	if f.reads != 0 {
		t.Fatalf("after 100 Events: decided %d times, want 0 until the reaction", f.reads)
	}
	if f.fire() || f.reads != 1 || st.count() != 0 {
		t.Fatalf("the due reaction: decided %d times, %d streams; want 1 and none (undecided)", f.reads, st.count())
	}
	// The first prompt is saved, in many writes: one more decision starts it.
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(rolloutTurns)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		f.note(write)
	}
	if f.fire() || f.reads != 2 || st.count() != 1 {
		t.Fatalf("after the first prompt: decided %d times, %d streams; want 2 and 1", f.reads, st.count())
	}
	if want := int64(len(metaLine(cfg.Repo, "")) + strings.Index(rolloutTurns, `"UserMessage"`)); f.fed < want || f.fed > int64(len(metaLine(cfg.Repo, ""))+len(rolloutTurns)) {
		t.Fatalf("fed %d bytes to the decider, want the file once (past the user item, %d)", f.fed, want)
	}
	if _, sess := st.first(); sess.changes() != 1 {
		t.Fatalf("the started stream got %d Changed, want 1", sess.changes())
	}
	// Started, writes that add lines call Changed and never decide again.
	file, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(`{"timestamp":"t","type":"event_msg","payload":{"type":"task_complete","turn_id":"t2"}}` + "\n")
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		f.note(write)
	}
	f.fire()
	if _, sess := st.first(); f.reads != 2 || sess.changes() != 2 {
		t.Fatalf("after starting: decided %d times, %d Changed; want 2 and 2", f.reads, sess.changes())
	}
}

// A rollout that can't be read for now (here its mode) is reported once
// and read again at its next change: the follow goes on, and streams once
// the file can be read.
func TestFollowRolloutRetriesAfterAReadError(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	f := followRollout(t, metaLine("", ""))
	waitFor(t, "the waiting report", func() bool { return f.reports.count(reportWaiting) == 1 })
	if err := os.Chmod(f.r.Path, 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(f.r.Path, time.Now(), time.Now()); err != nil { // a change, unread
		t.Fatal(err)
	}
	waitFor(t, "the read error reported", func() bool { return f.reports.count("can't read its saved file for now") == 1 })
	if err := os.Chmod(f.r.Path, 0o600); err != nil {
		t.Fatal(err)
	}
	f.append(t, rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		t.Fatalf("FollowRollout returned (%v)", err)
	default:
	}
	if n := f.reports.count("can't read its saved file for now"); n != 1 {
		t.Fatalf("reported the read error %d times, want once: %q", n, f.reports.all())
	}
}

// Another file of the day folder (another session's rollout, which Codex
// compresses when inactive) changing or going never stops the follow, nor
// is it read.
func TestFollowRolloutIgnoresOtherFiles(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	other := filepath.Join(filepath.Dir(f.r.Path), rolloutName("01a17007-0000-7000-8000-0000000000b2"))
	if err := os.WriteFile(other, []byte("x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * trigger.DefaultDebounce)
	if err := os.Rename(other, other+".zst"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(other + ".zst"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * trigger.DefaultDebounce)
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		t.Fatalf("FollowRollout returned (%v) on another file's change: %q", err, f.reports.all())
	default:
	}
	if f.reports.count(reportRemoved) != 0 {
		t.Fatalf("another file's removal was reported: %q", f.reports.all())
	}
}

// windowID is a continuation's window (thread) ID in these tests.
const windowID = "01a17007-0000-7000-8000-0000000000a2"

// continuationName is rolloutID's continuation file name for window, saved
// at time ts (as Codex names it: rollout-<time>-<id>_<window>.jsonl).
func continuationName(ts, window string) string {
	return "rollout-" + ts + "-" + rolloutID + "_" + window + ".jsonl"
}

// resumedTurn is a continuation's content: its session_meta (naming the
// window) and a third turn.
func resumedTurn(cwd string) string {
	return strings.Replace(metaLine(cwd, ""), rolloutID, windowID, 1) +
		`{"timestamp":"2030-01-03T09:00:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t3"}}
{"timestamp":"2030-01-03T09:00:00.000Z","type":"turn_context","payload":{"turn_id":"t3","model":"model-2"}}
{"timestamp":"2030-01-03T09:00:01.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t3","item":{"type":"UserMessage","id":"u3","content":[{"type":"text","text":"and again"}]}}}
{"timestamp":"2030-01-03T09:00:02.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t3","item":{"type":"AgentMessage","id":"m4","content":[{"type":"Text","text":"Again."}]}}}
{"timestamp":"2030-01-03T09:00:03.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t3"}}
`
}

// streamed is what the stream's transcript holds (the last started).
func (f *rolloutFollowing) streamed(t *testing.T) []byte {
	t.Helper()
	tr, _ := f.starter.last()
	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	return data
}

// foldMatchesConvert checks the stream's transcript folds to what Convert
// writes for it, with the user items of every file.
func foldMatchesConvert(t *testing.T, tr []byte, users ...string) {
	t.Helper()
	opts := transcript.Options{Agent: codexLabel, CLIVersion: "test"}
	fold := transcript.NewFolder(opts)
	if _, err := fold.Apply(transcript.NewCodexRolloutAdapter().Feed(tr)); err != nil {
		t.Fatal(err)
	}
	want, err := transcript.Convert(tr, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := fold.Lines(); !bytes.Equal(got, want) {
		t.Fatalf("fold differs from Convert\n got %s\nwant %s", got, want)
	}
	for _, u := range users {
		if _, ok := fold.Line(u); !ok {
			t.Fatalf("no line for %s in %s", u, fold.Lines())
		}
	}
}

// A resumed session's turns, saved by Codex to a continuation file (in
// today's folder, made for it), stream after the first file's: the stream
// reading the first file itself is stopped (left open) and started again
// on the session's log, the files' lines in order.
func TestFollowRolloutFollowsAContinuation(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	resumed := resumedTurn(f.cfg.Repo)
	today := dayFolder(time.Now())
	path := writeRollout(t, f.cfg, today, continuationName("2030-01-03T09-00-00", windowID), resumed)
	want := metaLine("", "") + rolloutTurns + resumed
	waitFor(t, "the continuation streamed", func() bool {
		_, last := f.starter.last()
		return f.starter.count() == 2 && string(f.streamed(t)) == want && last.changes() > 0 // told after it starts
	})
	if f.reports.count("following its continuation") != 1 {
		t.Fatalf("reports %q", f.reports.all())
	}
	if _, first := f.starter.first(); first.log() != callsStopped {
		t.Fatalf("the first file's stream: calls %q, want %q (stopped, left open)", first.log(), callsStopped)
	}
	if tr, sess := f.starter.last(); tr.FormatTag != formatRollout || sess.changes() == 0 {
		t.Fatalf("the log's stream: format %q, %d Changed; want %q and some", tr.FormatTag, sess.changes(), formatRollout)
	}
	// A later write to the continuation follows too.
	more := `{"timestamp":"2030-01-03T09:01:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t4"}}` + "\n"
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(more)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the continuation's write", func() bool { return string(f.streamed(t)) == want+more })
	foldMatchesConvert(t, f.streamed(t), "u1", "u2", "u3")
}

// Continuations there at the start are taken in name (time) order, a
// half-written one waits for its session_meta, and one naming another
// session is refused and left out.
func TestFollowRolloutChainAtStart(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	rep := &reports{}
	cfg.Report = rep.report
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns)
	second := "01a17007-0000-7000-8000-0000000000a3"
	writeRollout(t, cfg, "2030/01/02", continuationName("2030-01-02T05-00-00", windowID), resumedTurn(cfg.Repo))
	later := strings.ReplaceAll(resumedTurn(cfg.Repo), windowID, second)
	later = strings.ReplaceAll(later, `"u3"`, `"u4"`)
	writeRollout(t, cfg, "2030/01/04", continuationName("2030-01-04T05-00-00", second), "") // session_meta not written yet
	writeRollout(t, cfg, "2030/01/03", continuationName("2030-01-03T05-00-00", "01a17007-0000-7000-8000-0000000000ff"),
		strings.Replace(metaLine(cfg.Repo, ""), rolloutID, "01a17007-0000-7000-8000-0000000000b2", 1))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	st := &fakeStarter{}
	done := make(chan error, 1)
	go func() { done <- FollowRollout(ctx, cfg, Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}, st) }()
	f := &rolloutFollowing{cfg: cfg, starter: st, reports: rep, done: done}
	waitFor(t, "the stream to start", func() bool { return st.count() == 1 })
	first := metaLine(cfg.Repo, "") + rolloutTurns + resumedTurn(cfg.Repo)
	waitFor(t, "the first two files", func() bool { return string(f.streamed(t)) == first })
	if rep.count("names session") != 1 {
		t.Fatalf("the other session's file is not refused once: %q", rep.all())
	}
	writeRollout(t, cfg, "2030/01/04", continuationName("2030-01-04T05-00-00", second), later)
	waitFor(t, "the third file, once written", func() bool { return string(f.streamed(t)) == first+later })
	foldMatchesConvert(t, f.streamed(t), "u1", "u3", "u4")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A session of one file is read where Codex saves it: no copy is made, and
// the unredacted copy an earlier build kept, and a log an earlier run left,
// are removed. Once it has a continuation, every run writes its log again
// from the files, whatever the log held.
func TestRolloutChainLogAcrossRuns(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	rep := &reports{}
	cfg.Report = rep.report
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns)
	r := Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}
	logs := filepath.Join(append([]string{cfg.Repo}, logDir...)...)
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{plainLogName(rolloutID), rolloutLogName(rolloutID)} {
		if err := os.WriteFile(filepath.Join(logs, name), []byte("an earlier run's copy\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	run := func() []string {
		c, err := openChain(cfg, r)
		if err != nil {
			t.Fatal(err)
		}
		defer c.close()
		if _, err := c.sync(); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(logs)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}
	if got := run(); len(got) != 0 {
		t.Fatalf("a session of one file: the log folder holds %q, want nothing", got)
	}
	writeRollout(t, cfg, "2030/01/03", continuationName("2030-01-03T09-00-00", windowID), resumedTurn(cfg.Repo))
	want := metaLine(cfg.Repo, "") + rolloutTurns + resumedTurn(cfg.Repo)
	for _, prior := range []string{"", "not the session\n", want + "doubled\n"} {
		if prior != "" {
			if err := os.WriteFile(logPathOf(cfg.Repo, rolloutLogName(rolloutID)), []byte(prior), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got := run(); len(got) != 1 || got[0] != rolloutLogName(rolloutID) {
			t.Fatalf("with a continuation: the log folder holds %q", got)
		}
		data, err := os.ReadFile(logPathOf(cfg.Repo, rolloutLogName(rolloutID)))
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != want {
			t.Fatalf("over %q: logged %q, want %q", prior, data, want)
		}
	}
	if len(rep.all()) != 0 {
		t.Fatalf("reports %q", rep.all())
	}
}

func TestContinuationName(t *testing.T) {
	t.Parallel()
	// The shape of a real continuation, saved after a resume.
	const orig, window = "01a1ae29-0000-7000-8000-000000000001", "01a1ae34-b312-7ae3-873f-35e89fa37366"
	name := "rollout-2026-11-05T16-14-11-" + orig + "_" + window + ".jsonl"
	if got := continuation(name, orig); got != window {
		t.Fatalf("continuation(%q) = %q", name, got)
	}
	for _, n := range []string{
		"rollout-2026-11-05T16-14-11-" + orig + ".jsonl",                    // the first file
		"rollout-2026-11-05T16-14-11-" + orig + "_" + window + ".jsonl.zst", // compressed
		"rollout-2026-11-05T16-14-11-" + window + "_" + orig + ".jsonl",     // another session's
		"rollout-2026-11-05T16-14-11-" + orig + "_notanid.jsonl",
	} {
		if got := continuation(n, orig); got != "" {
			t.Errorf("continuation(%q) = %q, want none", n, got)
		}
	}
}

// failingWriter writes the first n bytes to w, then fails.
type failingWriter struct {
	w io.Writer
	n int
}

func (f *failingWriter) Write(p []byte) (int, error) {
	if f.n <= 0 {
		return 0, errors.New("disk full")
	}
	k := min(len(p), f.n)
	f.n -= k
	if _, err := f.w.Write(p[:k]); err != nil {
		return 0, err
	}
	if k < len(p) {
		return k, errors.New("disk full")
	}
	return k, nil
}

// A copy to the session's log that fails partway (disk full) is taken
// back: the next sync copies the range again, and the log holds each line
// once, whole. One that can't be taken back poisons the log.
func TestRolloutChainCopyFailsPartway(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, "")+rolloutTurns)
	writeRollout(t, cfg, "2030/01/03", continuationName("2030-01-03T09-00-00", windowID), resumedTurn(cfg.Repo))
	content := metaLine(cfg.Repo, "") + rolloutTurns + resumedTurn(cfg.Repo)
	c, err := openChain(cfg, Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo})
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
	c.write = &failingWriter{w: c.log, n: 100}
	if _, err := c.sync(); err == nil {
		t.Fatal("a failed copy succeeded")
	}
	c.write = nil
	if _, err := c.sync(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(logPathOf(cfg.Repo, rolloutLogName(rolloutID)))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != content {
		t.Fatalf("the log after a failed copy and a retry:\n%q\nwant\n%q", data, content)
	}
	c.err = errors.New("torn")
	if _, err := c.sync(); err == nil {
		t.Fatal("a poisoned log synced")
	}
}

// A continuation that can't be read for a moment (here its mode) is read
// again, not refused: the resumed turns stream once it can be read. One
// that isn't a rollout is refused, in a line the summary keeps.
func TestFollowRolloutContinuationReadError(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	resumed := resumedTurn(f.cfg.Repo)
	path := writeRollout(t, f.cfg, dayFolder(time.Now()), continuationName("2030-01-03T09-00-00", windowID), resumed)
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the read error reported", func() bool { return f.reports.count("can't read its file") == 1 })
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	want := metaLine("", "") + rolloutTurns + resumed
	waitFor(t, "the continuation streamed", func() bool { return string(f.streamed(t)) == want })
	if f.reports.count(NotStreaming) != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
	writeRollout(t, f.cfg, dayFolder(time.Now()), continuationName("2030-01-03T10-00-00", "01a17007-0000-7000-8000-0000000000a9"), "not a rollout\n")
	waitFor(t, "the bad file refused", func() bool {
		return f.reports.count(NotStreaming+" "+rolloutID+": its file") == 1
	})
}

// A first file rewritten shorter than what was streamed (Codex only
// appends) stops the follow with a reason, never tearing a line.
func TestFollowRolloutRewrittenShorter(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the whole file streamed", func() bool {
		return f.starter.count() == 1 && string(f.streamed(t)) == metaLine("", "")+rolloutTurns
	})
	short := metaLine("", "") + strings.SplitAfter(rolloutTurns, "\n")[0]
	if err := os.WriteFile(f.r.Path, []byte(short), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.returned(t); !errors.Is(err, errRewritten) {
		t.Fatalf("FollowRollout = %v, want the rewrite refused", err)
	}
	<-f.done      //nolint:errcheck // seen by returned
	f.done <- nil // expected: the cleanup must not see it
	if _, sess := f.starter.last(); f.starter.count() != 1 || sess.log() != callsStopped {
		t.Fatalf("%d streams, the last's calls %q; want 1, stopped", f.starter.count(), sess.log())
	}
}
