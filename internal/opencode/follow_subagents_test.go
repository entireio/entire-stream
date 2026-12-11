package opencode

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The activity rule: when a subagent is exported (due, on a look; changed:
// the database changed), when a poll asks for its export (wake), and what
// an export notes (exported).
func TestSubagentActivity(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	// child is a subagent final-exported long ago, changed by mod.
	child := func(mod func(*tracked)) *tracked {
		c := &tracked{parent: testID, changedAt: ago(time.Hour), slowAt: ago(time.Hour), final: true}
		if mod != nil {
			mod(c)
		}
		return c
	}
	window := func(c *tracked) { c.activeUntil, c.final = now.Add(time.Second), false }
	launching := func(c *tracked) { c.calling, c.changedAt, c.final = true, ago(4*time.Minute), false }
	working := func(c *tracked) { c.unfinished, c.changedAt, c.final = true, ago(4*time.Minute), false }
	stuck := func(slow time.Duration) func(*tracked) {
		return func(c *tracked) { c.calling, c.changedAt, c.slowAt = true, ago(6*time.Minute), ago(slow) }
	}
	stuckWorking := func(slow time.Duration) func(*tracked) {
		return func(c *tracked) { c.unfinished, c.changedAt, c.slowAt = true, ago(6*time.Minute), ago(slow) }
	}
	for _, tt := range []struct {
		name          string
		c             *tracked
		changed       bool
		wantDue, wake bool
	}{
		{"asks again", child(func(c *tracked) { c.again = true }), false, true, false},
		{"in its window, a change", child(window), true, true, true},
		{"in its window, no change", child(window), false, false, true},
		{"being launched, a change", child(launching), true, true, false},
		{"being launched, no change", child(launching), false, false, false},
		{"working, a change", child(working), true, true, false},
		{"stuck, not final-exported", child(func(c *tracked) { stuck(time.Hour)(c); c.final = false }), false, true, true},
		{"stuck, a change within a minute", child(stuck(30 * time.Second)), true, false, false},
		{"stuck, a change after a minute", child(stuck(61 * time.Second)), true, true, false},
		{"stuck, no change after a minute", child(stuck(61 * time.Second)), false, false, false},
		{"done, a change", child(nil), true, false, false},
		{"done, not final-exported", child(func(c *tracked) { c.final = false }), false, true, true},
		{"done, its export failed", child(func(c *tracked) { c.final, c.failed = false, true }), false, false, false},
		{"failed, not final-exported, a change", child(func(c *tracked) { c.final, c.failed = false, true }), true, true, false},
		{"failed after its final export, a change", child(func(c *tracked) { c.failed = true }), true, true, false},
		{"failed after its final export, no change", child(func(c *tracked) { c.failed = true }), false, false, false},
		{"stuck working, a change within a minute", child(stuckWorking(30 * time.Second)), true, false, false},
		{"stuck working, a change after a minute", child(stuckWorking(61 * time.Second)), true, true, false},
		{"exactly stuckAfter, calling, a change", child(func(c *tracked) { c.calling, c.changedAt, c.slowAt = true, ago(stuckAfter), ago(30*time.Second) }), true, false, false},
		{"exactly stuckEvery since slowAt, a change", child(stuck(stuckEvery)), true, true, false},
		{"at the end of its window", child(func(c *tracked) { c.activeUntil = now }), false, false, false},
		{"at the end of its window, a change", child(func(c *tracked) { c.activeUntil = now }), true, false, false},
	} {
		if got := due(tt.c, now, tt.changed, false); got != tt.wantDue {
			t.Errorf("%s: due = %v, want %v", tt.name, got, tt.wantDue)
		}
		if got := wake(tt.c, now); got != tt.wake {
			t.Errorf("%s: wake = %v, want %v", tt.name, got, tt.wake)
		}
	}
	// The end's look (forced) exports a stuck subagent whatever its last
	// export's time, and still not a done, final-exported one.
	for _, tt := range []struct {
		name string
		c    *tracked
		want bool
	}{
		{"stuck, within a minute", child(stuck(30 * time.Second)), true},
		{"stuck working, within a minute", child(stuckWorking(30 * time.Second)), true},
		{"done", child(nil), false},
		{"done, its export failed", child(func(c *tracked) { c.failed = true }), true},
	} {
		if got := due(tt.c, now, true, true); got != tt.want {
			t.Errorf("the end, %s: due = %v, want %v", tt.name, got, tt.want)
		}
	}
	// The root: a poll asks for its export in its window only.
	if !wake(&tracked{activeUntil: now.Add(time.Second)}, now) || wake(&tracked{}, now) {
		t.Error("the root is woken outside its window, or not in it")
	}
	// An export of an active subagent is not its final one; of an inactive
	// one it is, and a stuck one's notes when (for stuckEvery).
	c := child(func(c *tracked) { window(c); c.final = true })
	if exported(c, now); c.final {
		t.Error("an export in its window was taken as its final one")
	}
	c = child(func(c *tracked) { stuck(time.Hour)(c); c.final = false })
	if exported(c, now); !c.final || !c.slowAt.Equal(now) {
		t.Errorf("a stuck subagent's export: final %v, slowAt %v; want final, now", c.final, c.slowAt)
	}
	c = child(func(c *tracked) { stuckWorking(time.Hour)(c); c.final = false })
	if exported(c, now); !c.final || !c.slowAt.Equal(now) {
		t.Errorf("a stuck working subagent's export: final %v, slowAt %v; want final, now", c.final, c.slowAt)
	}
	c = child(func(c *tracked) { c.final = false })
	if exported(c, now); !c.final || !c.slowAt.Equal(ago(time.Hour)) {
		t.Errorf("a done subagent's export: final %v, slowAt %v; want final, unchanged", c.final, c.slowAt)
	}
}

const grandChild = "ses_g1"

func childStream(id string) string { return testID + ":agent:" + id }

// textPart is a text part saying text.
func textPart(text string) string { return `{"id":"prt_x","type":"text","text":"` + text + `"}` }

// childDir is testID's folder of subagent logs.
func childDir(repo string) string {
	return filepath.Join(repo, ".entire", "tmp", "opencode", testID+".subagents")
}

// refusal is the start of the report of a refused subagent of root.
func refusal(root, child string) string { return NotStreaming + " " + root + "'s subagent " + child }

// startFollow follows session root (listed in the checkout), started with st.
func startFollow(t *testing.T, o *fakeOpenCode, root string, st Starter) (end chan struct{}, done chan error) {
	t.Helper()
	o.sessions(t, root, o.cfg.Repo)
	s, err := Locate(t.Context(), o.cfg, root)
	if err != nil {
		t.Fatal(err)
	}
	return follow(t, o, s, st)
}

// A running task call names its subagent: the subagent streams while it
// runs, as the root's child, with the naming that links its card and its
// own launches, its log and .parent in the root's child folder (which List
// never shows); at the end every session is ended, flushed and stopped.
func TestFollowStreamsARunningSubagent(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, version)
			o.exportsAs(t, testID, exportOf(testID, "", false, taskPart("prt_t1", testChild, "running")))
			o.exportsAs(t, testChild, exportOf(testChild, testID, false, textPart("working")))
			st := &fakeStarter{}
			end, done := startFollow(t, o, testID, st)
			waitFor(t, "the subagent's stream", func() bool { _, ok := st.transcript(childStream(testChild)); return ok })
			tr, _ := st.transcript(childStream(testChild))
			if tr.ParentSessionID != testID || tr.Subagents == nil || tr.Subagents.ChildSessionID(grandChild) != childStream(grandChild) || tr.FormatTag != formatSubagents {
				t.Errorf("subagent transcript: parent %q, naming %v, format %q", tr.ParentSessionID, tr.Subagents, tr.FormatTag)
			}
			if root, _ := st.transcript(testID); root.ParentSessionID != "" || root.Subagents == nil {
				t.Errorf("root transcript: parent %q, naming %v", root.ParentSessionID, root.Subagents)
			}
			dir := childDir(o.cfg.Repo)
			if b, err := os.ReadFile(filepath.Join(dir, testChild+".parent")); err != nil || string(b) != testID {
				t.Errorf(".parent = %q, %v", b, err)
			}
			waitFor(t, "the subagent's log", func() bool {
				b, _ := os.ReadFile(filepath.Join(dir, testChild+".redacted.jsonl")) //nolint:errcheck // none yet: not yet
				return strings.Contains(string(b), "working")
			})
			close(end)
			finished(t, done)
			st.mu.Lock()
			for i, s := range st.sessions {
				if got := s.log(); got != endedFlushedStopped {
					t.Errorf("session %s: %q, want %q", st.starts[i].SessionID, got, endedFlushedStopped)
				}
			}
			st.mu.Unlock()
			if got, err := List(o.cfg.Repo); err != nil || len(got) != 1 || got[0].ID != testID {
				t.Errorf("List = %+v, %v; want the root only", got, err)
			}
		})
	}
}

// OpenCode 2's subagent tool names its subagent the same way, and a
// subagent's own launch streams as the root's child with its launcher as
// parent.
func TestFollowStreamsNestedSubagents(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "2.2.6")
	o.exportsAs(t, testID, exportV2Of(testID, "", testChild, "running"))
	o.exportsAs(t, testChild, exportV2Of(testChild, testID, grandChild, "completed"))
	o.exportsAs(t, grandChild, exportOf(grandChild, testChild, true, textPart("done")))
	st := &fakeStarter{}
	end, done := startFollow(t, o, testID, st)
	waitFor(t, "the nested subagent's stream", func() bool { _, ok := st.transcript(childStream(grandChild)); return ok })
	if tr, _ := st.transcript(childStream(grandChild)); tr.ParentSessionID != childStream(testChild) {
		t.Errorf("the nested subagent's parent is %q, want its launcher %q", tr.ParentSessionID, childStream(testChild))
	}
	close(end)
	finished(t, done)
}

// A subagent that names another parent and one whose ID isn't OpenCode's
// are refused, each said once: no stream, no file, no opencode run for the
// invalid ID.
func TestFollowRefusesSubagents(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.exportsAs(t, testID, exportOf(testID, "", false,
		taskPart("prt_t1", testChild, "running"),
		taskPart("prt_t2", "../x", "running")))
	o.exportsAs(t, testChild, exportOf(testChild, "ses_other", false))
	st := &fakeStarter{}
	end, done := startFollow(t, o, testID, st)
	waitFor(t, "the refusals", func() bool {
		r := o.reports.String()
		return strings.Contains(r, refusal(testID, testChild)) && strings.Contains(r, refusal(testID, `"../x"`))
	})
	o.touch(t) // another look: nothing said twice
	waitFor(t, "another export", func() bool { return o.exportsOf(testID) >= 2 })
	close(end)
	finished(t, done)
	if got := st.started(); !slices.Equal(got, []string{testID}) {
		t.Errorf("started %q, want the root only", got)
	}
	if n := o.exportsOf("../x"); n != 0 {
		t.Errorf("opencode exported an invalid ID %d times", n)
	}
	if _, err := os.Stat(childDir(o.cfg.Repo)); err == nil {
		t.Error("a refused subagent left a child folder")
	}
	r := o.reports.String()
	if strings.Count(r, refusal(testID, testChild)) != 1 || !strings.Contains(r, `names "ses_other" as its parent`) || strings.Count(r, refusal(testID, `"../x"`)) != 1 {
		t.Errorf("refusals not said once each:\n%s", r)
	}
}

// A subagent whose stream ID would pass entire-api's 128 characters is
// refused, never exported.
func TestFollowRefusesATooLongSubagentID(t *testing.T) {
	t.Parallel()
	root, child := "ses_"+strings.Repeat("r", 70), "ses_"+strings.Repeat("c", 60) // 74+7+64 = 145
	o := newFakeOpenCode(t, "1.18.33")
	o.exportsAs(t, root, exportOf(root, "", false, taskPart("prt_t1", child, "running")))
	o.exportsAs(t, child, exportOf(child, root, false))
	st := &fakeStarter{}
	end, done := startFollow(t, o, root, st)
	waitFor(t, "the refusal", func() bool { return strings.Contains(o.reports.String(), refusal(root, child)+": its stream ID") })
	close(end)
	finished(t, done)
	if n := o.exportsOf(child); n != 0 || len(st.started()) != 1 {
		t.Errorf("a too long subagent was exported %d times, started %q", n, st.started())
	}
}

// A subagent whose first export fails leaves no file and is tried again
// when its launcher is exported again.
func TestFollowRetriesASubagentsFirstExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.exportsAs(t, testID, exportOf(testID, "", false, taskPart("prt_t1", testChild, "running")))
	// No export-ses_c1.json yet: its export fails.
	st := &fakeStarter{}
	end, done := startFollow(t, o, testID, st)
	waitFor(t, "the failure's report", func() bool { return strings.Contains(o.reports.String(), "Cannot export OpenCode subagent "+testChild) })
	if _, ok := st.transcript(childStream(testChild)); ok {
		t.Fatal("a subagent whose export failed was started")
	}
	if _, err := os.Stat(childDir(o.cfg.Repo)); err == nil {
		t.Fatal("a subagent whose export failed left a child folder")
	}
	o.exportsAs(t, testChild, exportOf(testChild, testID, false))
	o.touch(t)
	waitFor(t, "the subagent's stream", func() bool { _, ok := st.transcript(childStream(testChild)); return ok })
	close(end)
	finished(t, done)
}

// A subagent whose first export can't be read (opencode ran, but its
// output is cut short) is tried again when its launcher is exported again,
// as a failed one is: it is not refused.
func TestFollowRetriesASubagentsUnreadableFirstExport(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.exportsAs(t, testID, exportOf(testID, "", false, taskPart("prt_t1", testChild, "running")))
	full := exportOf(testChild, testID, false)
	o.exportsAs(t, testChild, full[:len(full)/2])
	st := &fakeStarter{}
	end, done := startFollow(t, o, testID, st)
	waitFor(t, "the failure's report", func() bool { return strings.Contains(o.reports.String(), "Cannot export OpenCode subagent "+testChild) })
	if _, ok := st.transcript(childStream(testChild)); ok {
		t.Fatal("a subagent whose export can't be read was started")
	}
	o.exportsAs(t, testChild, full)
	o.touch(t)
	waitFor(t, "the subagent's stream", func() bool { _, ok := st.transcript(childStream(testChild)); return ok })
	close(end)
	finished(t, done)
	if r := o.reports.String(); strings.Contains(r, refusal(testID, testChild)) {
		t.Errorf("a subagent whose first export was cut short was refused:\n%s", r)
	}
}

// A subagent whose export fails every time it is named is never started:
// the closing summary says so once, as it does a refused one (said once,
// when refused, not again at the end).
func TestFollowSaysANeverStartedSubagent(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.exportsAs(t, testID, exportOf(testID, "", false,
		taskPart("prt_t1", testChild, "running"),
		taskPart("prt_t2", testChild2, "running")))
	// No export-ses_c1.json: its export always fails.
	o.exportsAs(t, testChild2, exportOf(testChild2, "ses_other", false))
	st := &fakeStarter{}
	end, done := startFollow(t, o, testID, st)
	waitFor(t, "the failure's report", func() bool { return strings.Contains(o.reports.String(), "Cannot export OpenCode subagent "+testChild) })
	o.touch(t) // named again: fails again
	waitFor(t, "another export", func() bool { return o.exportsOf(testChild) >= 2 })
	close(end)
	finished(t, done)
	r := o.reports.String()
	if n := strings.Count(r, refusal(testID, testChild)); n != 1 {
		t.Errorf("the never started subagent is said %d times, want once:\n%s", n, r)
	}
	if n := strings.Count(r, refusal(testID, testChild2)); n != 1 {
		t.Errorf("the refused subagent is said %d times, want once:\n%s", n, r)
	}
}

// childFailingStarter fails a subagent's start fails times (always when
// negative), and starts every other.
type childFailingStarter struct {
	fakeStarter

	fails int
}

func (f *childFailingStarter) Start(ctx context.Context, tr sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	if tr.ParentSessionID != "" && f.fails != 0 {
		f.fails--
		f.mu.Unlock()
		return nil, errors.New("the stream's lock is held")
	}
	f.mu.Unlock()
	return f.fakeStarter.Start(ctx, tr)
}

// A subagent's stream that can't start is a retry, not a stopped stream:
// its report never says "cannot start its stream" (the status's serious
// lines, which a subagent's start never drops). Started on a retry, it is
// not in the closing summary; never started, it is there once.
func TestFollowRetriesASubagentsStart(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		fails   int
		started bool
	}{
		{"fails once", 1, true},
		{"always fails", -1, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := newFakeOpenCode(t, "1.18.33")
			o.exportsAs(t, testID, exportOf(testID, "", false, taskPart("prt_t1", testChild, "running")))
			o.exportsAs(t, testChild, exportOf(testChild, testID, false))
			st := &childFailingStarter{fails: tt.fails}
			end, done := startFollow(t, o, testID, st)
			waitFor(t, "the failure's report", func() bool { return strings.Contains(o.reports.String(), "Cannot stream OpenCode subagent "+testChild) })
			n := o.exportsOf(testChild)
			waitFor(t, "the retry", func() bool { o.touch(t); return o.exportsOf(testChild) > n })
			if tt.started {
				waitFor(t, "the subagent's stream", func() bool { _, ok := st.transcript(childStream(testChild)); return ok })
			}
			close(end)
			finished(t, done)
			r := o.reports.String()
			if strings.Contains(r, "cannot start its stream") {
				t.Errorf("a subagent's start failure reads as a stopped stream:\n%s", r)
			}
			want := 0
			if !tt.started {
				want = 1
			}
			if got := strings.Count(r, refusal(testID, testChild)); got != want {
				t.Errorf("the subagent is said not streaming %d times, want %d:\n%s", got, want, r)
			}
		})
	}
}

// A resumed run finds its subagents again: from the root's export and from
// the child folder (one whose launching call was undone since, which the
// root no longer names), each started with the parent its .parent holds.
// A .parent naming no session of the root's is skipped and said.
func TestFollowResumesSubagents(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	o.exportsAs(t, testID, exportOf(testID, "", true, taskPart("prt_t1", testChild, "completed")))
	o.exportsAs(t, testChild, exportOf(testChild, testID, true, textPart("done")))
	o.exportsAs(t, grandChild, exportOf(grandChild, testChild, true, textPart("done")))
	first := &fakeStarter{}
	end, done := startFollow(t, o, testID, first)
	waitFor(t, "the subagent's stream", func() bool { _, ok := first.transcript(childStream(testChild)); return ok })
	close(end)
	finished(t, done)
	// An earlier run also followed grandChild (its call undone since), and
	// one whose .parent is bad.
	repo := o.cfg.Repo
	if err := writeParent(repo, place{root: testID, id: grandChild}, childStream(testChild)); err != nil {
		t.Fatal(err)
	}
	if err := writeParent(repo, place{root: testID, id: "ses_bad"}, "ses_elsewhere"); err != nil {
		t.Fatal(err)
	}
	again := &fakeStarter{}
	end, done = startFollow(t, o, testID, again)
	waitFor(t, "both subagents' streams", func() bool {
		_, a := again.transcript(childStream(testChild))
		_, b := again.transcript(childStream(grandChild))
		return a && b
	})
	if tr, _ := again.transcript(childStream(grandChild)); tr.ParentSessionID != childStream(testChild) {
		t.Errorf("the seeded subagent's parent is %q, want %q (its .parent)", tr.ParentSessionID, childStream(testChild))
	}
	close(end)
	finished(t, done)
	if _, ok := again.transcript(childStream("ses_bad")); ok {
		t.Error("a subagent with a bad .parent was started")
	}
	if !strings.Contains(o.reports.String(), refusal(testID, "ses_bad")) {
		t.Errorf("the bad .parent is not said:\n%s", o.reports.String())
	}
}

// At most maxChildren subagents per root; the next is said once. It sets
// maxChildren, so it is not parallel (parallel tests run after it).
func TestFollowCapsSubagents(t *testing.T) { //nolint:paralleltest // sets maxChildren, which the parallel tests read
	saved := maxChildren
	maxChildren = 2
	t.Cleanup(func() { maxChildren = saved })
	o := newFakeOpenCode(t, "1.18.33")
	var parts []string
	for _, id := range []string{testChild, testChild2, "ses_c3"} {
		parts = append(parts, taskPart("prt_"+id, id, "completed"))
		o.exportsAs(t, id, exportOf(id, testID, true, textPart("done")))
	}
	o.exportsAs(t, testID, exportOf(testID, "", true, parts...))
	st := &fakeStarter{}
	end, done := startFollow(t, o, testID, st)
	waitFor(t, "the cap's report", func() bool { return strings.Contains(o.reports.String(), "the limit is 2 subagents a session") })
	close(end)
	finished(t, done)
	if got := st.started(); !slices.Equal(got, []string{testID, childStream(testChild), childStream(testChild2)}) {
		t.Errorf("started %q, want the root and the first 2 subagents", got)
	}
}
