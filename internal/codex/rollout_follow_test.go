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
	"github.com/fsnotify/fsnotify"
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
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), content)
	r := Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}
	ctx, cancel := context.WithCancel(t.Context())
	f := &rolloutFollowing{cfg: cfg, r: r, starter: &fakeStarter{}, reports: rep, cancel: cancel, done: make(chan error, 1)}
	go func() { f.done <- FollowRollout(ctx, cfg, r, f.starter) }()
	t.Cleanup(func() {
		cancel()
		if err := <-f.done; err != nil {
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
	time.Sleep(2 * changeDelay) // its writes are seen
	if n := f.starter.count(); n != 0 {
		t.Fatalf("started %d streams before the first prompt, want 0", n)
	}
	f.append(t, lines[3])
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	tr, _ := f.starter.first()
	if tr.SessionID != rolloutID || tr.Agent != AgentName || tr.CWD != f.cfg.Repo || tr.FormatTag != "codex-rollout" || tr.NewAdapter == nil || tr.Open == nil {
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
	if err := f.returned(t); err != nil {
		t.Fatalf("FollowRollout = %v, want nil", err)
	}
	if n := f.reports.count(reportNotFormat); n != 1 {
		t.Fatalf("reported the format %d times, want once: %q", n, f.reports.all())
	}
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
	tr, sess := f.starter.first()
	waitFor(t, "a change notification", func() bool { return sess.changes() > 0 })

	file, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	opts := transcript.Options{Agent: AgentName, CLIVersion: "0.5.1"} // the label only: Convert detects Codex
	fold := transcript.NewFolder(opts)
	if _, err := fold.Apply(tr.NewAdapter().Feed(data)); err != nil {
		t.Fatal(err)
	}
	want, err := transcript.Convert(data, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := fold.Lines(); !bytes.Equal(got, want) || len(want) == 0 {
		t.Fatalf("live fold differs from Convert\n got %s\nwant %s", got, want)
	}
}

// Ctrl-C stops the stream without ending it, as a daemon attach does.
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

// A rollout removed while followed is reported once, and the follow stops.
func TestFollowRolloutStopsWhenRemoved(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	if err := os.Remove(f.r.Path); err != nil {
		t.Fatal(err)
	}
	if err := f.returned(t); err != nil {
		t.Fatalf("FollowRollout = %v, want nil", err)
	}
	if n := f.reports.count(reportRemoved); n != 1 {
		t.Fatalf("reported the removal %d times, want once: %q", n, f.reports.all())
	}
	if _, sess := f.starter.first(); sess.log() != callsStopped {
		t.Fatalf("session calls = %q, want %q", sess.log(), callsStopped)
	}
}

// A rollout renamed (Codex compresses inactive ones) is reported the same.
func TestFollowRolloutStopsWhenRenamed(t *testing.T) {
	t.Parallel()
	f := followRollout(t, metaLine("", "")+rolloutTurns)
	waitFor(t, "the stream to start", func() bool { return f.starter.count() == 1 })
	if err := os.Rename(f.r.Path, filepath.Join(filepath.Dir(f.r.Path), "moved.jsonl")); err != nil {
		t.Fatal(err)
	}
	if err := f.returned(t); err != nil {
		t.Fatalf("FollowRollout = %v, want nil", err)
	}
	if n := f.reports.count(reportRemoved); n != 1 {
		t.Fatalf("reported the rename %d times, want once: %q", n, f.reports.all())
	}
}

// Before the stream starts, a burst of writes decides at most once per
// debounce: the prefix isn't reread on every write of a long first turn.
// The follower is driven directly, so no clock or sleep is involved.
func TestFollowRolloutDebouncesDeciding(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, ""))
	st := &fakeStarter{}
	f := &rolloutFollower{ctx: t.Context(), cfg: cfg, starter: st, r: Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo},
		dir: filepath.Dir(path), name: filepath.Base(path)}
	t.Cleanup(f.stop)
	write := fsnotify.Event{Name: path, Op: fsnotify.Write}
	for range 100 {
		if f.event(write) {
			t.Fatal("the follow ended on a write")
		}
	}
	if f.decides != 0 || f.changeAt.IsZero() {
		t.Fatalf("after 100 writes: decided %d times, due %v; want 0 and one reaction due", f.decides, f.changeAt)
	}
	if f.fire() || f.decides != 1 || st.count() != 0 {
		t.Fatalf("the due reaction: decided %d times, %d streams; want 1 and none (undecided)", f.decides, st.count())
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
		f.event(write)
	}
	if f.fire() || f.decides != 2 || st.count() != 1 {
		t.Fatalf("after the first prompt: decided %d times, %d streams; want 2 and 1", f.decides, st.count())
	}
	if _, sess := st.first(); sess.changes() != 1 {
		t.Fatalf("the started stream got %d Changed, want 1", sess.changes())
	}
	// Started, writes call Changed and never decide again.
	for range 100 {
		f.event(write)
	}
	f.fire()
	if _, sess := st.first(); f.decides != 2 || sess.changes() != 2 {
		t.Fatalf("after starting: decided %d times, %d Changed; want 2 and 2", f.decides, sess.changes())
	}
}
