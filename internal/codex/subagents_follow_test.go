package codex

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The event kinds the ingest is checked for.
const (
	kindOpen    = "session.open"
	kindSpawned = "subagent.spawned"
)

// fixtureRoot writes the subagent fixture's parent rollout as the root
// session's first file, and returns the session to follow.
func fixtureRoot(t *testing.T, cfg Config) Session {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "subagent", "parent.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	path := writeRollout(t, cfg, childDay(t, fixtureParent, 0), childRolloutName(fixtureParent), string(data))
	return Session{ID: fixtureParent, Dir: cfg.Repo, rollout: Rollout{ID: fixtureParent, Path: path, CWD: cfg.Repo}}
}

// spawningRoot writes rolloutID's first file, a session that spawns each
// of threads after its turns, and returns the session and the file's path.
// It is saved a few days ago: a resumed session's continuations are saved
// today.
func spawningRoot(t *testing.T, cfg Config, threads ...string) (Session, string) {
	t.Helper()
	var content strings.Builder
	content.WriteString(metaLine(cfg.Repo, "") + rolloutTurns + turnEnded)
	for _, th := range threads {
		content.WriteString(spawnLineOf(t, th))
	}
	path := writeRollout(t, cfg, dayFolder(time.Now().AddDate(0, 0, -3)), rolloutName(rolloutID), content.String())
	return Session{ID: rolloutID, Dir: cfg.Repo, rollout: Rollout{ID: rolloutID, Path: path, CWD: cfg.Repo}}, path
}

// childRollout is subagent thread's rollout, spawned by parent: the child
// fixture's lines after a session_meta naming them.
func childRollout(t *testing.T, thread, parent string) string {
	t.Helper()
	lines := fixtureLines(t, "child.jsonl")
	return subagentMeta(thread, parent) + string(bytes.Join(lines[1:], []byte("\n"))) + "\n"
}

// writeChild writes content as subagent thread's first file, in its day
// folder, and returns its path.
func writeChild(t *testing.T, cfg Config, thread, content string) string {
	t.Helper()
	return writeRollout(t, cfg, childDay(t, thread, 0), childRolloutName(thread), content)
}

func appendFile(t *testing.T, path, s string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString(s)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
}

// followOn runs follow on s with cfg (its Report replaced) and starter:
// launched when codex runs (Follow's end; following.exit closes it), else
// as a resume with no end.
func followOn(t *testing.T, cfg Config, s Session, starter *fakeStarter, launched bool) *following {
	t.Helper()
	rep := &reports{}
	cfg.Report = rep.report
	f := &following{cfg: cfg, s: s, starter: starter, reports: rep, done: make(chan error, 1)}
	var end <-chan struct{}
	if launched {
		f.end = make(chan struct{})
		end = f.end
	}
	ctx, cancel := context.WithCancel(t.Context())
	go func() { f.done <- follow(ctx, cfg, s, starter, end) }()
	t.Cleanup(func() {
		cancel()
		<-f.done //nolint:errcheck // the tests check what they expect
	})
	return f
}

// started is the one Start of session id, failing unless there is
// exactly one.
func started(t *testing.T, s *fakeStarter, id string) (sessionsource.Transcript, *fakeSession) {
	t.Helper()
	ts, ss := s.of(id)
	if len(ts) != 1 {
		t.Fatalf("session %s started %d times", id, len(ts))
	}
	return ts[0], ss[0]
}

// told is session id's one stream once it was told of a change: its
// first, right after it starts.
func told(t *testing.T, s *fakeStarter, id string) *fakeSession {
	t.Helper()
	_, sess := started(t, s, id)
	waitFor(t, id+"'s first change", func() bool { return sess.changes() > 0 })
	return sess
}

func startedOnce(s *fakeStarter, id string) bool {
	ts, _ := s.of(id)
	return len(ts) == 1
}

// readAll is what transcript tr holds now.
func readAll(t *testing.T, tr sessionsource.Transcript) []byte {
	t.Helper()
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

// refusalOf starts the report that rolloutID's subagent thread isn't
// streamed.
func refusalOf(thread string) string {
	return NotStreaming + " " + rolloutID + "'s subagent " + thread
}

// A root that spawns a subagent: the subagent streams as
// <root>:agent:<thread>, its launcher's child, from its rollout with the
// response_item adapter (its events fold to what Convert writes for its
// rollout), naming its own subagents too; both close at the end.
func TestFollowSubagent(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	child, err := os.ReadFile(filepath.Join("testdata", "subagent", "child.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	writeChild(t, cfg, fixtureChild, string(child))
	s := fixtureRoot(t, cfg)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := fixtureParent + ":agent:" + fixtureChild
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	root, rootSess := started(t, f.starter, fixtureParent)
	if root.Subagents == nil || root.Subagents.ChildSessionID(fixtureChild) != id || !root.Subagents.OnePerChild {
		t.Fatalf("the root's subagent naming: %+v", root.Subagents)
	}
	tr, sess := started(t, f.starter, id)
	if tr.ParentSessionID != fixtureParent || tr.Agent != AgentName || tr.CWD != cfg.Repo || tr.FormatTag != formatRollout || tr.Edits == nil {
		t.Fatalf("the subagent's transcript: %+v", tr)
	}
	if tr.Subagents == nil || tr.Subagents.ChildSessionID(threadA) != fixtureParent+":agent:"+threadA {
		t.Fatalf("the subagent's own subagents aren't named as the root's children: %+v", tr.Subagents)
	}
	if _, ok := tr.NewAdapter().(*transcript.CodexResponseRolloutAdapter); !ok {
		t.Fatalf("the subagent's adapter is a %T", tr.NewAdapter())
	}
	data := readAll(t, tr)
	if !bytes.Equal(data, child) {
		t.Fatal("the subagent's transcript isn't its rollout")
	}
	opts := transcript.Options{Agent: codexLabel, CLIVersion: "test"}
	fold := transcript.NewFolder(opts)
	if _, err := fold.Apply(tr.NewAdapter().Feed(data)); err != nil {
		t.Fatal(err)
	}
	want, err := transcript.Convert(data, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := fold.Lines(); !bytes.Equal(got, want) || !bytes.Contains(got, []byte("child done")) {
		t.Fatalf("the subagent's fold differs from Convert\n got %s\nwant %s", got, want)
	}
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if rootSess.log() != callsEnded || sess.log() != callsEnded {
		t.Fatalf("session calls: root %q, subagent %q", rootSess.log(), sess.log())
	}
	if n := f.starter.count(); n != 2 {
		t.Fatalf("%d streams started", n)
	}
	if f.reports.count("Streaming Codex subagent "+fixtureChild) != 1 || f.reports.count(NotStreaming) != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// Through the real sessionsource to an ingest: the root's stream has one
// subagent.spawned, naming the subagent's stream; the subagent's
// session.open names the root as its parent; both are closed.
func TestFollowSubagentEvents(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	child, err := os.ReadFile(filepath.Join("testdata", "subagent", "child.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	writeChild(t, cfg, fixtureChild, string(child))
	s := fixtureRoot(t, cfg)
	in := newIngest(t)
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	end := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- Follow(t.Context(), cfg, s, sessionsource.NewStarter(client, sessionsource.Options{}), end)
	}()
	id := fixtureParent + ":agent:" + fixtureChild
	waitFor(t, "the subagent's events", func() bool { return len(in.received(id)) > 1 })
	close(end)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	rootEvents, childEvents := in.received(fixtureParent), in.received(id)
	var spawned []string
	for _, e := range rootEvents {
		if e.kind == kindSpawned {
			spawned = append(spawned, e.body)
		}
	}
	if len(spawned) != 1 || !strings.Contains(spawned[0], `"childSessionId":"`+id+`"`) {
		t.Fatalf("the root's subagent.spawned: %q", spawned)
	}
	if childEvents[0].kind != kindOpen || !strings.Contains(childEvents[0].body, `"parentSessionId":"`+fixtureParent+`"`) {
		t.Fatalf("the subagent's first event: %+v", childEvents[0])
	}
	for name, evs := range map[string][]ingestedEvent{"root": rootEvents, "subagent": childEvents} {
		if evs[len(evs)-1].kind != "session.close" {
			t.Fatalf("the %s's last event: %+v", name, evs[len(evs)-1])
		}
	}
}

// A subagent whose rollout is saved after its spawn record streams once it
// is.
func TestFollowSubagentWrittenLater(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	time.Sleep(2 * lookAgainEvery) // looked for, not written yet
	if n := f.starter.count(); n != 1 {
		t.Fatalf("%d streams before the subagent's rollout was saved", n)
	}
	writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	if tr, _ := started(t, f.starter, id); tr.ParentSessionID != rolloutID {
		t.Fatalf("parent %q", tr.ParentSessionID)
	}
	if f.reports.count(NotStreaming) != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// A subagent whose rollout names another parent, one no rollout of the
// session names (another session's), is never streamed: it waits for that
// parent to be verified (a file not read yet may name it), and the end says
// once why it wasn't streamed.
func TestFollowSubagentRefused(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, path := spawningRoot(t, cfg, thread)
	writeChild(t, cfg, thread, childRollout(t, thread, threadB))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	time.Sleep(lookAgainEvery) // the subagent looked for
	root := told(t, f.starter, rolloutID)
	before := root.changes()
	appendFile(t, path, spawnLineOf(t, thread)) // named again
	waitFor(t, "the root's change", func() bool { return root.changes() > before })
	time.Sleep(2 * lookAgainEvery)
	refusal := refusalOf(thread)
	if f.reports.count(refusal) != 0 {
		t.Fatalf("refused before the end: %q", f.reports.all())
	}
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 1 || f.reports.count(refusal) != 1 || f.reports.count("its saved file names "+threadB+" as its parent, which isn't this session or one of its subagents.") != 1 {
		t.Fatalf("%d streams, reports %q", n, f.reports.all())
	}
}

// A subagent's own subagent streams as the root's child, its parent the
// subagent's stream.
func TestFollowSubagentNested(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	child, grandchild := fresh(1), fresh(2)
	s, _ := spawningRoot(t, cfg, child)
	writeChild(t, cfg, child, childRollout(t, child, rolloutID)+spawnLineOf(t, grandchild))
	writeChild(t, cfg, grandchild, childRollout(t, grandchild, child))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	childID, grandchildID := rolloutID+":agent:"+child, rolloutID+":agent:"+grandchild
	waitFor(t, "the grandchild's stream", func() bool { return startedOnce(f.starter, grandchildID) })
	if tr, _ := started(t, f.starter, childID); tr.ParentSessionID != rolloutID {
		t.Fatalf("the child's parent: %q", tr.ParentSessionID)
	}
	if tr, _ := started(t, f.starter, grandchildID); tr.ParentSessionID != childID {
		t.Fatalf("the grandchild's parent: %q, want %q", tr.ParentSessionID, childID)
	}
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{rolloutID, childID, grandchildID} {
		if _, sess := started(t, f.starter, id); sess.log() != callsEnded {
			t.Fatalf("%s: calls %q", id, sess.log())
		}
	}
}

// Past the limit of subagents a root streams, one report; later subagents
// aren't followed.
func TestFollowSubagentLimit(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.limits.children = 2
	threads := []string{fresh(1), fresh(2), fresh(3), fresh(4)}
	s, path := spawningRoot(t, cfg, threads[:3]...)
	for _, th := range threads {
		writeChild(t, cfg, th, childRollout(t, th, rolloutID))
	}
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	limit := "Not streaming more Codex subagents of session " + rolloutID + ": the limit is 2."
	waitFor(t, "the limit's report", func() bool { return f.reports.count(limit) == 1 })
	waitFor(t, "two subagents", func() bool { return f.starter.count() == 3 })
	root := told(t, f.starter, rolloutID)
	before := root.changes()
	appendFile(t, path, spawnLineOf(t, threads[3]))
	waitFor(t, "the root's change", func() bool { return root.changes() > before })
	time.Sleep(2 * lookAgainEvery)
	if f.starter.count() != 3 || f.reports.count(limit) != 1 {
		t.Fatalf("%d streams, reports %q", f.starter.count(), f.reports.all())
	}
	for _, th := range threads[:2] {
		started(t, f.starter, rolloutID+":agent:"+th)
	}
}

// A subagent refused (its rollout not a subagent's) doesn't count toward
// the limit: once it is dropped, the limit's subagents still stream.
// Those waiting (for their rollout or their parent) count, as they are
// followed.
func TestFollowSubagentLimitCountsOnlyFollowed(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.limits.children = 2
	refused, a, b := fresh(1), fresh(2), fresh(3)
	s, path := spawningRoot(t, cfg, refused)
	writeChild(t, cfg, refused, strings.Replace(metaLine(cfg.Repo, ""), rolloutID, refused, 1))
	for _, th := range []string{a, b} {
		writeChild(t, cfg, th, childRollout(t, th, rolloutID))
	}
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	waitFor(t, "the refusal", func() bool { return f.reports.count(refusalOf(refused)) == 1 })
	appendFile(t, path, spawnLineOf(t, a)+spawnLineOf(t, b))
	for _, th := range []string{a, b} {
		waitFor(t, th+"'s stream", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+th) })
	}
	if f.reports.count("the limit is") != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// Refused subagents don't count toward the limit, but they are bounded
// all the same: a file naming many (fabricated, or not subagents') stops
// being followed past 4 times the limit, said once, and the day folders
// watched for subagents stay within 3 times the limit.
func TestFollowSubagentRefusedAreBounded(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.limits.children = 2
	var mu sync.Mutex
	asked := map[string]bool{}
	cfg.limits.failWatch = func(day string) error {
		mu.Lock()
		defer mu.Unlock()
		asked[day] = true
		return nil
	}
	var refused []string
	for i := range 12 {
		th := idAt(time.Now().AddDate(0, 0, -10*(i+1)), i+1)
		refused = append(refused, th)
	}
	s, path := spawningRoot(t, cfg)
	for _, th := range refused {
		writeChild(t, cfg, th, strings.Replace(metaLine(cfg.Repo, ""), rolloutID, th, 1))
	}
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	// Named one at a time, each refused before the next: never two
	// followed at once, the limit never reached.
	for _, th := range refused[:8] {
		appendFile(t, path, spawnLineOf(t, th))
		waitFor(t, th+"'s refusal", func() bool { return f.reports.count(refusalOf(th)) == 1 })
	}
	bound := "Not following more Codex subagents of session " + rolloutID + ": 8 were named"
	for _, th := range refused[8:] {
		appendFile(t, path, spawnLineOf(t, th))
	}
	waitFor(t, "the bound's report", func() bool { return f.reports.count(bound) == 1 })
	a := fresh(1)
	writeChild(t, cfg, a, childRollout(t, a, rolloutID))
	root := told(t, f.starter, rolloutID)
	before := root.changes()
	appendFile(t, path, spawnLineOf(t, a))
	waitFor(t, "the root's change", func() bool { return root.changes() > before })
	time.Sleep(2 * lookAgainEvery)
	if f.starter.count() != 1 || f.reports.count(bound) != 1 {
		t.Fatalf("%d streams, reports %q", f.starter.count(), f.reports.all())
	}
	for _, th := range refused[8:] {
		if f.reports.count(refusalOf(th)) != 0 {
			t.Fatalf("%s followed past the bound: reports %q", th, f.reports.all())
		}
	}
	// The root's own day folders: its file's, yesterday's and today's.
	rootDays := map[string]bool{}
	for _, d := range []string{dayFolder(time.Now().AddDate(0, 0, -3)), dayFolder(time.Now().AddDate(0, 0, -1)), dayFolder(time.Now())} {
		rootDays[d] = true
	}
	mu.Lock()
	defer mu.Unlock()
	n := 0
	for day := range asked {
		if !rootDays[day] {
			n++
		}
	}
	if n > 6 {
		t.Fatalf("%d day folders watched for subagents, want at most 6: %v", n, asked)
	}
}

// A subagent whose rollout names as its parent a subagent the session
// tracks but never located (its file never saved) waits for it, and the
// end says so, not that the parent isn't one of the session's.
func TestFollowSubagentParentNeverLocated(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	parent, thread := fresh(1), fresh(2)
	s, _ := spawningRoot(t, cfg, parent, thread)
	writeChild(t, cfg, thread, childRollout(t, thread, parent))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	time.Sleep(lookAgainEvery) // the subagents looked for
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if f.reports.count(refusalOf(thread)+": it waits for its parent "+parent+", not verified yet.") != 1 || f.reports.count("isn't this session or one of its subagents") != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// A subagent's stream that fails to start is reported once and started
// again later; one never started is said at the end.
func TestFollowSubagentStartFails(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	retried, never := fresh(1), fresh(2)
	s, _ := spawningRoot(t, cfg, retried, never)
	writeChild(t, cfg, retried, childRollout(t, retried, rolloutID))
	writeChild(t, cfg, never, childRollout(t, never, rolloutID))
	var failures, nevers atomic.Int32
	starter := &fakeStarter{fail: func(tr sessionsource.Transcript) error {
		switch tr.SessionID {
		case rolloutID + ":agent:" + retried:
			if failures.Add(1) == 1 {
				return errors.New("locked")
			}
		case rolloutID + ":agent:" + never:
			return errors.New("locked for good, try " + strconv.Itoa(int(nevers.Add(1)))) // said once all the same
		}
		return nil
	}}
	f := followOn(t, cfg, s, starter, true)
	waitFor(t, "the retried start", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+retried) })
	waitFor(t, "the failing start tried again", func() bool { return nevers.Load() >= 2 })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	for _, th := range []string{retried, never} {
		if n := f.reports.count("Cannot stream Codex subagent " + th + " yet"); n != 1 {
			t.Fatalf("%s: retry reported %d times: %q", th, n, f.reports.all())
		}
	}
	if f.reports.count(refusalOf(never)+": it could not be started") != 1 || f.reports.count(refusalOf(retried)) != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// A subagent's rollout that turns out to take the item path (a future
// Codex) is never streamed with the response_item adapter: its stream is
// stopped once that is known, and said once.
func TestFollowSubagentItemPath(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	turn := strings.SplitAfter(rolloutTurns, "\n")
	path := writeChild(t, cfg, thread, subagentMeta(thread, rolloutID)+turn[0]) // undecided
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	appendFile(t, path, strings.Join(turn[1:], "")) // a user item in its first turn
	_, sess := started(t, f.starter, id)
	waitFor(t, "the subagent stopped", func() bool { return sess.log() == callsStopped })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if sess.log() != callsStopped || f.reports.count(refusalOf(thread)) != 1 {
		t.Fatalf("calls %q, reports %q", sess.log(), f.reports.all())
	}
}

// A spawn record restated, and a subagent's rollout rewritten shorter with
// its spawn record read again, start no subagent twice.
func TestFollowSubagentNamedAgain(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	child, grandchild := fresh(1), fresh(2)
	s, path := spawningRoot(t, cfg, child, child)
	childPath := writeChild(t, cfg, child, childRollout(t, child, rolloutID)+spawnLineOf(t, grandchild))
	writeChild(t, cfg, grandchild, childRollout(t, grandchild, child))
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	childID, grandchildID := rolloutID+":agent:"+child, rolloutID+":agent:"+grandchild
	waitFor(t, "the grandchild's stream", func() bool { return startedOnce(f.starter, grandchildID) })
	root, sess := told(t, f.starter, rolloutID), told(t, f.starter, childID)
	rootBefore, childBefore := root.changes(), sess.changes()
	appendFile(t, path, spawnLineOf(t, child))
	if err := os.WriteFile(childPath, []byte(subagentMeta(child, rolloutID)+spawnLineOf(t, grandchild)), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the changes", func() bool { return root.changes() > rootBefore && sess.changes() > childBefore })
	time.Sleep(2 * lookAgainEvery)
	if n := f.starter.count(); n != 3 {
		t.Fatalf("%d streams started, want 3", n)
	}
}

// A continuation of the root restarts the root's stream only: its
// subagents keep streaming.
func TestFollowSubagentAcrossAContinuation(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	childPath := writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	writeRollout(t, cfg, dayFolder(time.Now()), continuationName("2030-01-03T09-00-00", windowID), resumedTurn(cfg.Repo))
	waitFor(t, "the root's stream on its log", func() bool { ts, _ := f.starter.of(rolloutID); return len(ts) == 2 })
	sess := told(t, f.starter, id)
	before := sess.changes()
	appendFile(t, childPath, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t9"}}`+"\n")
	waitFor(t, "the subagent's change", func() bool { return sess.changes() > before })
	if sess.log() != "" {
		t.Fatalf("the subagent's stream: calls %q, want none", sess.log())
	}
}

// A write to a subagent's rollout wakes its stream, whether codex was
// launched (the subagent's file is not judged as another session's) or the
// session resumed.
func TestFollowSubagentWakes(t *testing.T) {
	t.Parallel()
	for _, launched := range []bool{false, true} {
		cfg := rolloutConfig(t)
		thread := fresh(1)
		s, _ := spawningRoot(t, cfg, thread)
		childPath := writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
		f := followOn(t, cfg, s, &fakeStarter{}, launched)
		id := rolloutID + ":agent:" + thread
		waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
		sess := told(t, f.starter, id)
		before := sess.changes()
		appendFile(t, childPath, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t9"}}`+"\n")
		waitFor(t, "the subagent's change", func() bool { return sess.changes() > before })
		if f.reports.count(NotStreaming) != 0 {
			t.Fatalf("launched %v: reports %q", launched, f.reports.all())
		}
	}
}

// startRecorder records the sessions a real Starter starts.
type startRecorder struct {
	*sessionsource.Starter

	mu  sync.Mutex
	ids []string
}

func (r *startRecorder) Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	s, err := r.Starter.Start(ctx, t)
	if err == nil {
		r.mu.Lock()
		r.ids = append(r.ids, t.SessionID)
		r.mu.Unlock()
	}
	return s, err
}

func (r *startRecorder) count(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.ids {
		if s == id {
			n++
		}
	}
	return n
}

func (r *startRecorder) has(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.ids {
		if s == id {
			return true
		}
	}
	return false
}

// A resumed session finds the subagent its earlier run streamed: both
// streams resume where they were acked, nothing sent twice.
func TestFollowSubagentResumed(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	childPath := writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	id := rolloutID + ":agent:" + thread
	in := newIngest(t)
	state := filepath.Join(cfg.Repo, ".entire", "tmp", "streams")
	run := func(more string) {
		client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}, StateDir: state})
		defer client.Close()
		rec := &startRecorder{Starter: sessionsource.NewStarter(client, sessionsource.Options{})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- follow(ctx, cfg, s, rec, nil) }()
		waitFor(t, "both streams", func() bool { return rec.has(rolloutID) && rec.has(id) })
		if more != "" {
			n := len(in.received(id))
			appendFile(t, childPath, more)
			waitFor(t, "the subagent's new events", func() bool { return len(in.received(id)) > n })
		}
		waitQuiet(t, in, rolloutID, id)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	run("")
	first := len(in.received(id))
	run(`{"timestamp":"2026-12-10T23:10:14.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t9"}}` + "\n" +
		`{"timestamp":"2026-12-10T23:10:14.100Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"more"}]}}` + "\n")
	for _, session := range []string{rolloutID, id} {
		evs := in.received(session)
		seen, opens := map[int64]bool{}, 0
		for _, e := range evs {
			if e.stream != evs[0].stream || seen[e.seq] {
				t.Fatalf("%s: event %+v sent twice or on another stream", session, e)
			}
			seen[e.seq] = true
			if e.kind == kindOpen {
				opens++
			}
		}
		if opens != 1 {
			t.Fatalf("%s: %d session.open", session, opens)
		}
	}
	if len(in.received(id)) <= first {
		t.Fatal("the resumed subagent sent nothing new")
	}
}

// waitQuiet waits until the ingest received events for every session and
// none for 500 ms.
func waitQuiet(t *testing.T, in *ingest, sessions ...string) {
	t.Helper()
	count := func() int {
		n := 0
		for _, s := range sessions {
			if len(in.received(s)) == 0 {
				return -1
			}
			n += len(in.received(s))
		}
		return n
	}
	last, since := count(), time.Now()
	waitFor(t, "the ingest to settle", func() bool {
		if n := count(); n != last || n < 0 {
			last, since = n, time.Now()
			return false
		}
		return time.Since(since) >= 500*time.Millisecond
	})
}

// A subagent whose day folder can't be watched still streams its changes
// as they are written, read at every look, not only at the end; the
// failure is said once.
func TestFollowSubagentUnwatched(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := idAt(time.Now().AddDate(0, 0, -10), 1) // a day folder no one else watches
	day := childDay(t, thread, 0)
	cfg.limits.failWatch = func(d string) error {
		if d == day {
			return errors.New("no more watches")
		}
		return nil
	}
	s, _ := spawningRoot(t, cfg, thread)
	childPath := writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	sess := told(t, f.starter, id)
	before := sess.changes()
	appendFile(t, childPath, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"token_count","info":null}}`+"\n")
	waitFor(t, "the subagent's change before the end", func() bool { return sess.changes() > before })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if n := f.reports.count("Codex subagent " + thread + ": can't watch its folder"); n != 1 {
		t.Fatalf("watch failure reported %d times: %q", n, f.reports.all())
	}
}

// A subagent whose rollout isn't saved yet is looked for less and less
// often, but its rollout's creation in its own day folder (watched from
// its spawn) is seen at once.
func TestFollowSubagentSavedLate(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.limits.minRetry, cfg.limits.maxRetry = time.Minute, time.Minute // looked for at once, then not for a minute
	thread := idAt(time.Now().AddDate(0, 0, -10), 1)
	s, _ := spawningRoot(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	time.Sleep(2 * lookAgainEvery)
	writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	saved := time.Now()
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+thread) })
	if took := time.Since(saved); took > 15*time.Second {
		t.Fatalf("the subagent started %s after its rollout was saved", took)
	}
}

// A spawn whose rollout is never saved: at the end, one line says so, and
// nothing streams for it.
func TestFollowSubagentNeverSaved(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if n := f.reports.count(refusalOf(thread) + ": its saved file was never found."); n != 1 || f.starter.count() != 1 {
		t.Fatalf("%d streams; the line said %d times: %q", f.starter.count(), n, f.reports.all())
	}
}

// When the root's stream can't go on at the end (its restart on its log
// after a continuation couldn't read its file), its subagents' streams are
// said to be stopped and left open, not left unsaid.
func TestFollowSubagentRootUnreadableAtTheEnd(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, path := spawningRoot(t, cfg, thread)
	childPath := writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	writeRollout(t, cfg, dayFolder(time.Now()), continuationName("2030-01-03T09-00-00", windowID), resumedTurn(cfg.Repo))
	waitFor(t, "the root's read failure", func() bool { return f.reports.count("can't read its saved file for now") >= 1 })
	// The root's stream not started again yet, its subagent streams on.
	sess := told(t, f.starter, id)
	before := sess.changes()
	appendFile(t, childPath, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"token_count","info":null}}`+"\n")
	waitFor(t, "the subagent's change", func() bool { return sess.changes() > before })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if sess.log() != callsStopped || f.reports.count("Codex subagent "+thread+": stopped streaming with its session (its session's follow stopped)") != 1 || f.reports.count("nothing was streamed") != 0 {
		t.Fatalf("subagent calls %q, reports %q", sess.log(), f.reports.all())
	}
}

// When the root's follow is over before the end (its file removed: Codex
// compresses inactive sessions), its subagents' streams are said to be
// stopped and left open, not stopped unsaid; a follow cancelled (the
// command interrupted) says nothing of them.
func TestFollowSubagentRootGone(t *testing.T) {
	t.Parallel()
	for name, cancelled := range map[string]bool{"gone": false, "cancelled": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := rolloutConfig(t)
			thread := fresh(1)
			s, path := spawningRoot(t, cfg, thread)
			writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
			rep := &reports{}
			cfg.Report = rep.report
			starter := &fakeStarter{}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- follow(ctx, cfg, s, starter, make(chan struct{})) }()
			id := rolloutID + ":agent:" + thread
			waitFor(t, "the subagent's stream", func() bool { return startedOnce(starter, id) })
			if cancelled {
				cancel()
			} else if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("follow did not return")
			}
			_, sess := started(t, starter, id)
			said := rep.count("Codex subagent " + thread + ": stopped streaming with its session")
			switch {
			case cancelled && (err != nil || said != 0 || sess.log() != callsStopped):
				t.Fatalf("cancelled: err %v, subagent calls %q, reports %q", err, sess.log(), rep.all())
			case !cancelled && (!errors.Is(err, sessionsource.ErrTranscriptGone) || said != 1 || sess.log() != callsStopped):
				t.Fatalf("gone: err %v, subagent calls %q, reports %q", err, sess.log(), rep.all())
			}
		})
	}
}

// childMidTurn is subagent thread's rollout (spawned by rolloutID) with
// its turn still running.
func childMidTurn(thread string) string {
	return subagentMeta(thread, rolloutID) +
		`{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"c1"}}` + "\n" +
		`{"timestamp":"2026-12-10T23:10:13.100Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"work"}]}}` + "\n"
}

const childTurnDone = `{"timestamp":"2026-12-10T23:10:20.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"c1"}}` + "\n"

// awaitDone waits for the follow's result once its end was closed.
func (f *following) awaitDone(t *testing.T) error {
	t.Helper()
	select {
	case err := <-f.done:
		f.done <- err // for the cleanup
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("follow did not return")
		return nil
	}
}

// codex exits while the root's turn is over but its subagent's, written
// during this run, still runs (Codex runs it on in the background): the
// follow drains until the subagent's turn ends, then ends both; nothing the
// subagent writes before is cut off.
func TestFollowSubagentTurnRunsAtTheEnd(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	childPath := writeChild(t, cfg, thread, childMidTurn(thread))
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	close(f.end)
	waitFor(t, "the drain", func() bool { return f.reports.count("still running") == 1 })
	_, sess := started(t, f.starter, id)
	if sess.log() != "" {
		t.Fatalf("the subagent's stream, its turn running: calls %q", sess.log())
	}
	before := sess.changes()
	appendFile(t, childPath, childTurnDone)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	_, root := started(t, f.starter, rolloutID)
	if sess.log() != callsEnded || root.log() != callsEnded || sess.changes() <= before {
		t.Fatalf("calls: subagent %q (%d Changed, %d before its turn ended), root %q", sess.log(), sess.changes(), before, root.log())
	}
	// The drain names the subagent whose turn runs, not the root's.
	if f.reports.count("codex exited while subagent "+thread+"'s turn was still running") != 1 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// quietMidTurn writes subagent thread's rollout, its turn running, last
// written an hour before the follow starts: a subagent an earlier run left
// mid-turn (Codex killed), or one still in a long command, written nothing
// since. Its path is returned.
func quietMidTurn(t *testing.T, cfg Config, thread string) string {
	t.Helper()
	path := writeChild(t, cfg, thread, childMidTurn(thread))
	earlier := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, earlier, earlier); err != nil {
		t.Fatal(err)
	}
	return path
}

// mayStillRun is the line said of subagent thread, left mid-turn and quiet
// since before the follow, at the end.
func mayStillRun(thread string) string {
	return "Codex subagent " + thread + ": its saved file ends mid-turn"
}

// A subagent whose rollout ends mid-turn, unchanged since before this run
// (an earlier run's, Codex killed mid-subagent), holds nothing: once codex
// exits the session ends at once, with no drain. Its stream isn't closed
// mid-turn either (its turn may yet run: TestFollowSubagentQuietTurnOnResume):
// it is stopped, left open, and said so. (One written during the run is
// drained: TestFollowSubagentTurnRunsAtTheEnd.)
func TestFollowSubagentStaleTurnHoldsNothing(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.TurnIdle = time.Minute
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	s.launched = time.Now()
	quietMidTurn(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	close(f.end)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	_, root := started(t, f.starter, rolloutID)
	_, sess := started(t, f.starter, id)
	if root.log() != callsEnded || sess.log() != callsStopped || f.reports.count("still running") != 0 || f.reports.count(mayStillRun(thread)) != 1 {
		t.Fatalf("calls: root %q, subagent %q; reports %q", root.log(), sess.log(), f.reports.all())
	}
}

// A resume (no launch time: the follow's start is the line) of a session
// whose subagent still runs in the background, quiet in a long command
// since before the resume: when codex exits, the root ends, and the
// subagent's stream isn't closed while its turn may run (its later writes
// would never stream): it is stopped, left open, and the line says a resume
// streams the rest.
func TestFollowSubagentQuietTurnOnResume(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	quietMidTurn(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	close(f.end)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	_, root := started(t, f.starter, rolloutID)
	_, sess := started(t, f.starter, id)
	if root.log() != callsEnded || sess.log() != callsStopped {
		t.Fatalf("calls: root %q, subagent %q; reports %q", root.log(), sess.log(), f.reports.all())
	}
	if !slices.ContainsFunc(f.reports.all(), func(r string) bool {
		return strings.HasPrefix(r, mayStillRun(thread)) && strings.Contains(r, "may still run") && strings.Contains(r, "'entire stream codex -- resume "+rolloutID+"'")
	}) {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// A subagent quiet since before the follow that writes again during it
// (its long command over) is live: its turn holds the end, drained as any.
func TestFollowSubagentQuietTurnWritesAgain(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	path := quietMidTurn(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + thread
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	sess := told(t, f.starter, id)
	before := sess.changes()
	appendFile(t, path, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"token_count","info":null}}`+"\n")
	waitFor(t, "the subagent's change", func() bool { return sess.changes() > before })
	close(f.end)
	waitFor(t, "the drain", func() bool {
		return f.reports.count("codex exited while subagent "+thread+"'s turn was still running") == 1
	})
	appendFile(t, path, childTurnDone)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	if sess.log() != callsEnded || f.reports.count(mayStillRun(thread)) != 0 {
		t.Fatalf("subagent calls %q; reports %q", sess.log(), f.reports.all())
	}
}

// Draining, the subagents' writes count: while the root waits on a subagent
// that writes on, the drain doesn't give up saying the turn wrote nothing.
func TestFollowSubagentDrainCountsItsWrites(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cfg.TurnIdle = 1500 * time.Millisecond
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	childPath := writeChild(t, cfg, thread, childMidTurn(thread)) // written during this run
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+thread) })
	close(f.end)
	waitFor(t, "the drain", func() bool { return f.reports.count("still running") == 1 })
	for range 5 { // 5 s of writes, a write every 0.5 s
		time.Sleep(500 * time.Millisecond)
		appendFile(t, childPath, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"token_count","info":null}}`+"\n")
		time.Sleep(500 * time.Millisecond)
		appendFile(t, childPath, `{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"token_count","info":null}}`+"\n")
	}
	if n := f.reports.count("wrote nothing"); n != 0 {
		t.Fatalf("the drain gave up while the subagent wrote: %q", f.reports.all())
	}
	// Quiet now, its turn still running: the drain gives up, the subagent's
	// stream stopped and left open, said once.
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	_, sess := started(t, f.starter, rolloutID+":agent:"+thread)
	if sess.log() != callsStopped || f.reports.count("subagent "+thread+"'s turn wrote nothing") != 1 || f.reports.count("its turn wrote nothing") != 0 || f.reports.count("Codex subagent "+thread+": stopped streaming") != 0 {
		t.Fatalf("subagent calls %q, reports %q", sess.log(), f.reports.all())
	}
}

// A Ctrl-C while a subagent's turn still runs closes the session, but stops
// the running subagent's stream, left open (a resume streams the rest),
// and says so, the terminal too.
func TestFollowSubagentQuitWhileItsTurnRuns(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	quit := make(chan struct{})
	cfg.Quit = quit
	var n notices
	cfg.Notice = n.notice
	running, done := fresh(1), fresh(2)
	s, _ := spawningRoot(t, cfg, running, done)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	writeChild(t, cfg, running, childMidTurn(running)) // written during this run
	writeChild(t, cfg, done, childMidTurn(done)+childTurnDone)
	waitFor(t, "both subagents", func() bool { return f.starter.count() == 3 })
	close(f.end)
	waitFor(t, "the drain", func() bool { return f.reports.count("still running") == 1 })
	close(quit)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	_, root := started(t, f.starter, rolloutID)
	_, run := started(t, f.starter, rolloutID+":agent:"+running)
	_, fin := started(t, f.starter, rolloutID+":agent:"+done)
	if root.log() != callsEnded || fin.log() != callsEnded || run.log() != callsStopped {
		t.Fatalf("calls: root %q, finished subagent %q, running subagent %q", root.log(), fin.log(), run.log())
	}
	if f.reports.count("subagent "+running+" is stopped") != 1 || f.reports.count("Codex subagent "+running+": its turn still runs") != 0 || f.reports.count("Codex subagent "+done+": its turn") != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
	if !slices.ContainsFunc(n.all(), func(s string) bool {
		return strings.Contains(s, "without the rest of subagent "+running+"'s turn, which Codex still runs") && strings.Contains(s, "subagent "+running+" is stopped") && !strings.Contains(s, done)
	}) {
		t.Fatalf("notices %q: the running subagent not named", n.all())
	}
}

// A Ctrl-C while only the root's turn runs says nothing of its subagents,
// whose turns are over.
func TestFollowSubagentQuitWhileTheRootsTurnRuns(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	quit := make(chan struct{})
	cfg.Quit = quit
	var n notices
	cfg.Notice = n.notice
	thread := fresh(1)
	s, path := spawningRoot(t, cfg, thread)
	appendFile(t, path, `{"timestamp":"2030-01-02T03:06:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t3"}}`+"\n")
	writeChild(t, cfg, thread, childMidTurn(thread)+childTurnDone)
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the subagent", func() bool { return f.starter.count() == 2 })
	close(f.end)
	waitFor(t, "the drain", func() bool { return f.reports.count("codex exited while a turn was still running") == 1 })
	close(quit)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	if all := n.all(); len(all) != 2 || !strings.Contains(all[1], "closing the session without the rest of the turn, which Codex still runs") || strings.Contains(all[1], "subagent") {
		t.Fatalf("notices %q", n.all())
	}
}

// A Ctrl-C while both the session's own turn and a subagent's run: the
// drain and the close name the session's own turn and the subagent's.
func TestFollowSubagentQuitWhileBothTurnsRun(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	quit := make(chan struct{})
	cfg.Quit = quit
	var n notices
	cfg.Notice = n.notice
	thread := fresh(1)
	s, path := spawningRoot(t, cfg, thread)
	appendFile(t, path, `{"timestamp":"2030-01-02T03:06:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t3"}}`+"\n")
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the root's stream", func() bool { return startedOnce(f.starter, rolloutID) })
	writeChild(t, cfg, thread, childMidTurn(thread)) // written during this run
	waitFor(t, "the subagent", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+thread) })
	close(f.end)
	both := "the session's own turn and subagent " + thread + "'s turn"
	waitFor(t, "the drain", func() bool { return f.reports.count("codex exited while "+both+" were still running") == 1 })
	close(quit)
	if err := f.awaitDone(t); err != nil {
		t.Fatal(err)
	}
	if all := n.all(); len(all) != 2 || !strings.Contains(all[1], "closing the session without the rest of "+both+", which Codex still runs") {
		t.Fatalf("notices %q", n.all())
	}
}

// A subagent named first by another rollout than its launcher's (a
// sibling's spawn record read in a subagent's file first; a grandchild in
// the root's, as a fork's copied lines name it) streams all the same, as
// the child of the launcher its rollout names, once that is the root or a
// subagent followed.
func TestFollowSubagentNamedByAnother(t *testing.T) {
	t.Parallel()
	t.Run("a sibling", func(t *testing.T) {
		t.Parallel()
		cfg := rolloutConfig(t)
		a, b := fresh(1), fresh(2)
		s, rootPath := spawningRoot(t, cfg, a)
		writeChild(t, cfg, a, childRollout(t, a, rolloutID)+spawnLineOf(t, b))
		writeChild(t, cfg, b, childRollout(t, b, rolloutID))
		f := followOn(t, cfg, s, &fakeStarter{}, false)
		waitFor(t, "B's stream", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+b) })
		appendFile(t, rootPath, spawnLineOf(t, b)) // the root's own spawn of B
		time.Sleep(2 * lookAgainEvery)
		if tr, _ := started(t, f.starter, rolloutID+":agent:"+b); tr.ParentSessionID != rolloutID || f.reports.count(NotStreaming) != 0 {
			t.Fatalf("B's parent %q, reports %q", tr.ParentSessionID, f.reports.all())
		}
	})
	t.Run("a grandchild", func(t *testing.T) {
		t.Parallel()
		cfg := rolloutConfig(t)
		child, grandchild := fresh(1), fresh(2)
		s, _ := spawningRoot(t, cfg, child, grandchild)
		writeChild(t, cfg, child, childRollout(t, child, rolloutID)+spawnLineOf(t, grandchild))
		writeChild(t, cfg, grandchild, childRollout(t, grandchild, child))
		f := followOn(t, cfg, s, &fakeStarter{}, false)
		id := rolloutID + ":agent:" + grandchild
		waitFor(t, "the grandchild's stream", func() bool { return startedOnce(f.starter, id) })
		if tr, _ := started(t, f.starter, id); tr.ParentSessionID != rolloutID+":agent:"+child || f.reports.count(NotStreaming) != 0 {
			t.Fatalf("the grandchild's parent %q, reports %q", tr.ParentSessionID, f.reports.all())
		}
	})
}

// A subagent's own spawn sends its card on the subagent's stream: through
// the real sessionsource, the subagent's stream (the response_item path)
// has one subagent.spawned, naming its subagent's stream, and the
// grandchild's names the subagent as its parent.
func TestFollowSubagentNestedEvents(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	grandchild := fresh(1)
	// The subagent's rollout with a spawn of its own: the parent fixture's
	// spawn_agent call, its SubAgentActivity started and its output (lines
	// 14, 16 and 17), naming the grandchild, before its last usage.
	parent, child := fixtureLines(t, "parent.jsonl"), fixtureLines(t, "child.jsonl")
	var spawnLines [][]byte
	for _, n := range []int{14, 16, 17} {
		spawnLines = append(spawnLines, bytes.ReplaceAll(parent[n-1], []byte(fixtureChild), []byte(grandchild)))
	}
	lines := slices.Concat(child[:15], spawnLines, child[15:])
	writeChild(t, cfg, fixtureChild, string(bytes.Join(lines, []byte("\n")))+"\n")
	writeChild(t, cfg, grandchild, childRollout(t, grandchild, fixtureChild))
	s := fixtureRoot(t, cfg)
	in := newIngest(t)
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	end := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- Follow(t.Context(), cfg, s, sessionsource.NewStarter(client, sessionsource.Options{}), end)
	}()
	childID, grandchildID := fixtureParent+":agent:"+fixtureChild, fixtureParent+":agent:"+grandchild
	waitFor(t, "the grandchild's events", func() bool { return len(in.received(grandchildID)) > 1 })
	close(end)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var spawned []string
	for _, e := range in.received(childID) {
		if e.kind == kindSpawned {
			spawned = append(spawned, e.body)
		}
	}
	if len(spawned) != 1 || !strings.Contains(spawned[0], `"childSessionId":"`+grandchildID+`"`) {
		t.Fatalf("the subagent's subagent.spawned: %q", spawned)
	}
	if open := in.received(grandchildID)[0]; open.kind != kindOpen || !strings.Contains(open.body, `"parentSessionId":"`+childID+`"`) {
		t.Fatalf("the grandchild's first event: %+v", open)
	}
}

// A forged spawn record of the root's own ID, or of the subagent itself,
// in a subagent's file streams nothing more (isolation).
func TestFollowSubagentSpawnOfItselfOrTheRoot(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	a := fresh(1)
	s, _ := spawningRoot(t, cfg, a)
	writeChild(t, cfg, a, childRollout(t, a, rolloutID)+spawnLineOf(t, rolloutID)+spawnLineOf(t, a))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "A's stream", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+a) })
	time.Sleep(2 * lookAgainEvery)
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if n := f.starter.count(); n != 2 {
		t.Fatalf("%d streams: %q", n, f.reports.all())
	}
}

// Through the real sessionsource: the root's continuation restarts
// its stream (combine); its one subagent.spawned is not sent twice, and the
// child stream isn't restarted.
func TestFollowSubagentCombineSendsNoSpawnTwice(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	child, err := os.ReadFile(filepath.Join("testdata", "subagent", "child.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	writeChild(t, cfg, fixtureChild, string(child))
	s := fixtureRoot(t, cfg)
	in := newIngest(t)
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	rec := &startRecorder{Starter: sessionsource.NewStarter(client, sessionsource.Options{})}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- follow(ctx, cfg, s, rec, nil) }()
	id := fixtureParent + ":agent:" + fixtureChild
	waitFor(t, "both", func() bool { return rec.has(fixtureParent) && rec.has(id) })
	waitQuiet(t, in, fixtureParent, id)
	writeRollout(t, cfg, dayFolder(time.Now()), "rollout-2030-01-03T09-00-00-"+fixtureParent+"_"+windowID+".jsonl", resumedTurn(cfg.Repo))
	waitFor(t, "the root's stream on its log", func() bool { return rec.count(fixtureParent) == 2 })
	waitQuiet(t, in, fixtureParent, id)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	spawned := map[int64]int{}
	streams := map[string]bool{}
	for _, e := range in.received(fixtureParent) {
		streams[e.stream] = true
		if e.kind == kindSpawned {
			spawned[e.seq]++
		}
	}
	if len(spawned) != 1 || rec.count(id) != 1 {
		t.Fatalf("the root's subagent.spawned by seq %v (%d streams); the subagent started %d times", spawned, len(streams), rec.count(id))
	}
}

// Two subagents the root names, whose rollouts name each other as their
// parent (a cycle, neither the root's nor a streamed subagent's): neither
// streams, and the end says why.
func TestFollowSubagentParentsInACycle(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	x, y := fresh(1), fresh(2)
	s, _ := spawningRoot(t, cfg, x, y)
	writeChild(t, cfg, x, childRollout(t, x, y))
	writeChild(t, cfg, y, childRollout(t, y, x))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	time.Sleep(3 * lookAgainEvery)
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	for _, th := range []string{x, y} {
		if ts, _ := f.starter.of(rolloutID + ":agent:" + th); len(ts) > 0 {
			t.Errorf("%s, in a cycle, streamed (parent %q)", th, ts[0].ParentSessionID)
		}
		if f.reports.count(refusalOf(th)) != 1 || f.reports.count("never found") != 0 {
			t.Errorf("%s not said once, or said never found: %q", th, f.reports.all())
		}
	}
}

// A subagent the root names, whose rollout names a parent subagent the
// follow hasn't verified yet (located after it), is not streamed while it
// waits; once that parent is refused (a foreign session's), neither is.
func TestFollowSubagentParentRefusedLater(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	x, p, foreign := fresh(1), fresh(2), fresh(3)
	s, _ := spawningRoot(t, cfg, x, p)
	writeChild(t, cfg, x, childRollout(t, x, p))
	writeChild(t, cfg, p, childRollout(t, p, foreign))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	time.Sleep(3 * lookAgainEvery)
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	for _, th := range []string{x, p} {
		if ts, _ := f.starter.of(rolloutID + ":agent:" + th); len(ts) > 0 {
			t.Errorf("%s streamed (parent %q), its parent a foreign session's subagent", th, ts[0].ParentSessionID)
		}
		if f.reports.count(refusalOf(th)) != 1 {
			t.Errorf("%s not said once: %q", th, f.reports.all())
		}
	}
}

// A subagent stopped for good (its rollout turns to the item path) stops
// the subagents it launched too, their streams left open, each said once.
func TestFollowSubagentLauncherStopped(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	p, g := fresh(1), fresh(2)
	s, _ := spawningRoot(t, cfg, p)
	turn := strings.SplitAfter(rolloutTurns, "\n")
	path := writeChild(t, cfg, p, subagentMeta(p, rolloutID)+turn[0]+spawnLineOf(t, g)) // undecided
	writeChild(t, cfg, g, childRollout(t, g, p))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	gid := rolloutID + ":agent:" + g
	waitFor(t, "the grandchild's stream", func() bool { return startedOnce(f.starter, gid) })
	appendFile(t, path, strings.Join(turn[1:], "")) // a user item: the item path
	_, sess := started(t, f.starter, gid)
	waitFor(t, "the grandchild stopped", func() bool { return sess.log() == callsStopped })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if sess.log() != callsStopped || f.reports.count(refusalOf(g)) != 1 || f.reports.count(refusalOf(p)) != 1 {
		t.Fatalf("calls %q, reports %q", sess.log(), f.reports.all())
	}
}

// A subagent's rollout found but unreadable (its mode) is read again,
// its error said once at its first failure, and the end says it couldn't
// be read, not that it was never found.
func TestFollowSubagentUnreadable(t *testing.T) {
	t.Parallel()
	skipUnreadable(t)
	cfg := rolloutConfig(t)
	thread := fresh(1)
	s, _ := spawningRoot(t, cfg, thread)
	p := writeChild(t, cfg, thread, childRollout(t, thread, rolloutID))
	if err := os.Chmod(p, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(p, 0o600) }) //nolint:errcheck // readable again for TempDir's removal
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	waitFor(t, "the read error", func() bool { return f.reports.count("can't read its saved file for now") == 1 })
	time.Sleep(3 * lookAgainEvery)
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if f.reports.count("can't read its saved file for now") != 1 || f.reports.count(refusalOf(thread)+": it couldn't be read: ") != 1 || f.reports.count("never found") != 0 {
		t.Fatalf("reports %q", f.reports.all())
	}
}

// A subagent named (in a sibling's file) before the root names its parent:
// it waits for its parent, and streams once that is verified.
func TestFollowSubagentParentNamedLater(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	a, c, g := fresh(1), fresh(2), fresh(3)
	s, rootPath := spawningRoot(t, cfg, a)
	writeChild(t, cfg, a, childRollout(t, a, rolloutID)+spawnLineOf(t, g))
	writeChild(t, cfg, g, childRollout(t, g, c))
	writeChild(t, cfg, c, childRollout(t, c, rolloutID))
	f := followOn(t, cfg, s, &fakeStarter{}, false)
	waitFor(t, "the sibling", func() bool { return startedOnce(f.starter, rolloutID+":agent:"+a) })
	time.Sleep(2 * lookAgainEvery)
	if f.reports.count(refusalOf(g)) != 0 {
		t.Fatalf("refused while its parent isn't named yet: %q", f.reports.all())
	}
	appendFile(t, rootPath, spawnLineOf(t, c))
	gid := rolloutID + ":agent:" + g
	waitFor(t, "the grandchild", func() bool { return startedOnce(f.starter, gid) })
	if ts, _ := f.starter.of(gid); ts[0].ParentSessionID != rolloutID+":agent:"+c {
		t.Fatalf("parent %q", ts[0].ParentSessionID)
	}
}

// A located subagent's rollout rewritten as another session's (its
// session_meta naming another ID and parent) is verified again: stopped,
// its stream left open, said once; the new content isn't streamed.
func TestFollowSubagentRewrittenAsAnother(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	c, foreign, other := fresh(1), fresh(2), fresh(3)
	s, _ := spawningRoot(t, cfg, c)
	path := writeChild(t, cfg, c, childRollout(t, c, rolloutID))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	id := rolloutID + ":agent:" + c
	waitFor(t, "the subagent's stream", func() bool { return startedOnce(f.starter, id) })
	sess := told(t, f.starter, id)
	time.Sleep(lookAgainEvery) // its first reads done
	before := sess.changes()
	data := childRollout(t, other, foreign) + strings.Repeat(`{"timestamp":"2026-12-10T23:10:13.000Z","type":"event_msg","payload":{"type":"token_count","info":null}}`+"\n", 50)
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the subagent stopped", func() bool { return sess.log() == callsStopped })
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	if sess.changes() != before || f.reports.count(refusalOf(c)+": its saved file was rewritten") != 1 {
		t.Fatalf("changes %d (before %d), reports %q", sess.changes(), before, f.reports.all())
	}
}

// The end looks at the subagents until nothing changes: a parent found in
// its last look lets the subagent waiting for it start.
func TestFollowSubagentParentFoundAtTheEnd(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	at := time.Now().AddDate(0, 0, -10) // day folders no one else watches
	x, p := idAt(at, 1), idAt(at, 2)
	days := childDays(spawn{thread: x})
	cfg.limits.failWatch = func(d string) error { // no Event: found only at a look
		if slices.Contains(days, d) {
			return errors.New("no more watches")
		}
		return nil
	}
	cfg.limits.minRetry, cfg.limits.maxRetry = time.Minute, time.Minute // looked for at once, then not before the end
	s, _ := spawningRoot(t, cfg, x, p)
	writeChild(t, cfg, x, childRollout(t, x, p))
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	time.Sleep(2 * lookAgainEvery)
	writeChild(t, cfg, p, childRollout(t, p, rolloutID))
	if err := f.exit(t); err != nil {
		t.Fatal(err)
	}
	for _, th := range []string{x, p} {
		if !startedOnce(f.starter, rolloutID+":agent:"+th) {
			t.Errorf("%s not streamed: %q", th, f.reports.all())
		}
	}
}

// Subagents named in the worst order (each waits for the next, whose
// rollout names the root last) are all found in one look: a subagent found
// looks again at once for those waiting for it, not after their wait.
func TestFollowSubagentChainFoundInOneLook(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	at := time.Now().AddDate(0, 0, -10) // day folders no one else watches
	ths := []string{idAt(at, 1), idAt(at, 2), idAt(at, 3)}
	days := childDays(spawn{thread: ths[0]})
	cfg.limits.failWatch = func(d string) error { // no Event: found only at a look
		if slices.Contains(days, d) {
			return errors.New("no more watches")
		}
		return nil
	}
	cfg.limits.minRetry, cfg.limits.maxRetry = time.Minute, time.Minute
	s, _ := spawningRoot(t, cfg, ths...)
	for i, th := range ths {
		parent := rolloutID
		if i+1 < len(ths) {
			parent = ths[i+1]
		}
		writeChild(t, cfg, th, childRollout(t, th, parent))
	}
	f := followOn(t, cfg, s, &fakeStarter{}, true)
	deadline := time.Now().Add(5 * time.Second)
	for f.starter.count() < len(ths)+1 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if n := f.starter.count(); n != len(ths)+1 {
		t.Fatalf("%d streams within 5 s, want %d; reports %q", n, len(ths)+1, f.reports.all())
	}
}
