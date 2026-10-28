package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/codex/codextest"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The session calls of an ended stream and of a stopped one, and the
// delta notifications' field.
const (
	callsEnded   = "ended,flush,stop"
	callsStopped = "stop"
	keyDelta     = "delta"
	keyItemID    = "itemId"
)

// fakeSession records what Follow asks of one started session.
type fakeSession struct {
	mu      sync.Mutex
	changed int
	calls   []string      // "ended", "flush", "stop", in order
	hang    chan struct{} // Flush waits for it (or its ctx) when set
}

func (s *fakeSession) Changed() { s.mu.Lock(); s.changed++; s.mu.Unlock() }
func (s *fakeSession) Ended()   { s.record("ended") }
func (s *fakeSession) Stop()    { s.record("stop") }

func (s *fakeSession) Flush(ctx context.Context) error {
	s.record("flush")
	if s.hang != nil {
		select {
		case <-s.hang:
		case <-ctx.Done():
		}
	}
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

func (s *fakeSession) changes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// fakeStarter records every Start.
type fakeStarter struct {
	hang     chan struct{} // given to every session's Flush
	mu       sync.Mutex
	starts   []sessionsource.Transcript
	sessions []*fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &fakeSession{hang: f.hang}
	f.starts = append(f.starts, t)
	f.sessions = append(f.sessions, s)
	return s, nil
}

func (f *fakeStarter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.starts)
}

func (f *fakeStarter) first() (sessionsource.Transcript, *fakeSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts[0], f.sessions[0]
}

// waitFor polls cond until it holds, failing after 5 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (r *reports) count(s string) int {
	n := 0
	for _, l := range r.all() {
		if strings.Contains(l, s) {
			n++
		}
	}
	return n
}

var fast = followTiming{
	discover:     discoverTiming{window: 100 * time.Millisecond, poll: 20 * time.Millisecond},
	retry:        20 * time.Millisecond,
	readyLimit:   5 * time.Second,
	flush:        30 * time.Millisecond,
	endQuiet:     50 * time.Millisecond,
	endSettleMax: 500 * time.Millisecond,
	historyWait:  5 * time.Second,
}

// follow runs followWith in the background; the channel gets its result.
func follow(ctx context.Context, cfg Config, s Session, st Starter, end <-chan struct{}, timing followTiming) <-chan error {
	done := make(chan error, 1)
	go func() { done <- followWith(ctx, cfg, s, st, end, timing) }()
	return done
}

func result(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Follow did not return")
		return nil
	}
}

// readLog is the thread's log entries.
func readLog(t *testing.T, repo, id string) []logEntry {
	t.Helper()
	f, err := openRead(repo, id)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	var out []logEntry
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		var e logEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, e)
	}
	return out
}

// describe is a log entry in short: op, method, item ID.
func describe(e logEntry) string {
	switch e.Op {
	case opItem:
		return e.Method + " " + entryItemID(e)
	case opHistory:
		return "history " + entryItemID(e)
	case opModel:
		return "model " + e.Model
	case opUsage:
		return "usage " + compactJSON(e.Total)
	}
	return e.Op + " " + e.ItemID
}

func turn(t *testing.T, id, status string, items ...map[string]any) json.RawMessage {
	t.Helper()
	tr := map[string]any{"id": id, "status": status, "startedAt": 1792880900, "items": items}
	if status != statusInProgress {
		tr["completedAt"] = 1792880910
	}
	b, err := json.Marshal(tr)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func notif(method, thread string, item map[string]any) codextest.Notification {
	return codextest.Notification{Method: method, Params: map[string]any{keyItem: item, fieldThreadID: thread, keyTurnID: "t2"}}
}

func userMsg(id, text string) map[string]any {
	return map[string]any{keyType: "userMessage", "id": id, keyContent: []any{map[string]any{keyType: keyText, keyText: text}}}
}

// A new session: discovered, subscribable only after a while, subscribed;
// its history, the items emitted while subscribing (overlapping it) and
// live items logged in order without duplicates; deltas coalesced; ended
// when Codex exits.
func TestFollowNewSession(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := expect(t, cfg)
	th := userThread(threadB, cfg.Repo, s.launchedAt.Unix())
	d.SetThread(th)
	d.SetResumable(threadB, false)
	d.SetHistory(threadB, []json.RawMessage{
		turn(t, "t1", statusCompleted, userMsg("u1", "hi"), agent("m1", "Hello")),
		turn(t, "t2", statusInProgress, userMsg("u2", "run ls"), command("c1", statusInProgress, "")),
	})
	d.OnRequest("thread/resume", func(json.RawMessage) []codextest.Notification {
		return []codextest.Notification{
			notif(methodItemCompleted, threadB, agent("m1", "Hello")),              // logged completed by history: dropped
			notif(methodItemStarted, threadB, command("c1", statusInProgress, "")), // open in history too
		}
	})
	st := &fakeStarter{}
	end := make(chan struct{})
	done := follow(t.Context(), cfg, s, st, end, fast)

	d.SetLoaded(threadB)
	d.Broadcast(methodThreadStarted, started(th))
	waitFor(t, "a failed subscribe", func() bool { return len(requests(d, "thread/resume")) > 0 })
	if st.count() != 0 {
		t.Fatal("the stream started before the subscribe succeeded")
	}
	d.SetResumable(threadB, true)
	waitFor(t, "the stream", func() bool { return st.count() == 1 })
	waitFor(t, "the history", func() bool { return len(requests(d, "thread/turns/list")) > 0 })

	d.ToSubscribers(threadB, methodItemStarted, notif(methodItemStarted, threadB, agent("m2", "")).Params)
	var fullB strings.Builder
	for _, piece := range []string{"Al", "l ", "do", "ne", "."} {
		fullB.WriteString(piece)
		d.ToSubscribers(threadB, "item/agentMessage/delta",
			map[string]any{fieldThreadID: threadB, keyTurnID: "t2", keyItemID: "m2", keyDelta: piece})
	}
	full := fullB.String()
	d.ToSubscribers(threadB, methodItemCompleted, notif(methodItemCompleted, threadB, command("c1", statusCompleted, "a\n")).Params)
	d.ToSubscribers(threadB, methodItemCompleted, notif(methodItemCompleted, threadB, agent("m2", full)).Params)
	d.ToSubscribers(threadB, methodItemCompleted, notif(methodItemCompleted, threadB, agent("m2", full)).Params) // repeated
	waitFor(t, "m2 logged completed", func() bool {
		for _, e := range readLog(t, cfg.Repo, threadB) {
			if describe(e) == completedM2 {
				return true
			}
		}
		return false
	})
	close(end)
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}

	// Text lines are written at the flush, so only their place between m2's
	// start and completion is fixed.
	var got []string
	var textB strings.Builder
	textIn := false
	for _, e := range readLog(t, cfg.Repo, threadB) {
		if e.Op == opText {
			textB.WriteString(e.Text)
			textIn = slices.Contains(got, "item/started m2") && !slices.Contains(got, completedM2)
			continue
		}
		got = append(got, describe(e))
	}
	if !textIn {
		t.Fatal("m2's text is not between its start and completion")
	}
	want := []string{
		"model " + testModel,
		historyU1, historyM1, "history u2", "history c1",
		"item/started c1",
		"item/started m2",
		"item/completed c1", completedM2,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("log:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if text := textB.String(); text != full {
		t.Fatalf("logged text %q, want %q", text, full)
	}

	tr, sess := st.first()
	if tr.SessionID != threadB || tr.Agent != AgentName || tr.CWD != cfg.Repo || tr.NewAdapter == nil || tr.FormatTag != "codex-daemon" {
		t.Fatalf("transcript = %+v", tr)
	}
	f, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if calls := sess.log(); calls != callsEnded {
		t.Fatalf("session calls = %s", calls)
	}
	if sess.changes() == 0 {
		t.Fatal("Changed never called")
	}
	if len(requests(d, "thread/unsubscribe")) != 1 {
		t.Fatal("not unsubscribed")
	}
	if r.count("Streaming Codex session "+threadB) != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}

// Deltas are coalesced: many in one flush interval make one text line.
func TestFollowCoalescesDeltas(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	d.SetLoaded(threadA)
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	st := &fakeStarter{}
	ctx, cancel := context.WithCancel(t.Context())
	timing := fast
	timing.flush = 300 * time.Millisecond
	done := follow(ctx, cfg, s, st, nil, timing)
	waitFor(t, "the stream", func() bool { return st.count() == 1 })
	waitFor(t, "the history", func() bool { return len(requests(d, "thread/turns/list")) > 0 })
	d.ToSubscribers(threadA, methodItemStarted, notif(methodItemStarted, threadA, agent("m1", "")).Params)
	for range 50 {
		d.ToSubscribers(threadA, "item/agentMessage/delta", map[string]any{fieldThreadID: threadA, keyItemID: "m1", keyDelta: "x"})
	}
	waitFor(t, "the text", func() bool {
		for _, e := range readLog(t, cfg.Repo, threadA) {
			if e.Op == opText {
				return true
			}
		}
		return false
	})
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	var lines, total int
	for _, e := range readLog(t, cfg.Repo, threadA) {
		if e.Op == opText {
			lines++
			total += len(e.Text)
		}
	}
	if total != 50 || lines > 3 {
		t.Fatalf("%d text lines with %d bytes, want 50 bytes in a few lines", lines, total)
	}
}

// resume <uuid>: Codex loads the thread later; it is never subscribed
// before. A model change from the subscribe is logged; ctx cancel
// unsubscribes and stops without ending.
func TestFollowWaitsUntilLoaded(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	newer := userThread(threadA, cfg.Repo, 100)
	newer.Model = "gpt-newer"
	d.SetThread(newer)
	st := &fakeStarter{}
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, nil, fast)
	waitFor(t, "loaded-list checks", func() bool { return len(requests(d, "thread/loaded/list")) >= 3 })
	if n := len(requests(d, "thread/resume")); n != 0 {
		t.Fatalf("%d subscribes of a thread that isn't loaded", n)
	}
	d.SetLoaded(threadA)
	waitFor(t, "the stream", func() bool { return st.count() == 1 })
	waitFor(t, "the history", func() bool { return len(requests(d, "thread/turns/list")) > 0 })
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	var models []string
	for _, e := range readLog(t, cfg.Repo, threadA) {
		if e.Op == opModel {
			models = append(models, e.Model)
		}
	}
	if strings.Join(models, ",") != testModel+",gpt-newer" {
		t.Fatalf("model lines = %v", models)
	}
	_, sess := st.first()
	if calls := sess.log(); calls != callsStopped {
		t.Fatalf("session calls = %s, want only stop", calls)
	}
	if len(requests(d, "thread/unsubscribe")) != 1 {
		t.Fatal("not unsubscribed after ctx cancel")
	}
}

func TestFollowEndBeforeDiscovery(t *testing.T) {
	t.Parallel()
	_, cfg, r := setup(t)
	s := expect(t, cfg)
	st := &fakeStarter{}
	end := make(chan struct{})
	close(end)
	if err := result(t, follow(t.Context(), cfg, s, st, end, fast)); err != nil {
		t.Fatal(err)
	}
	if st.count() != 0 || r.count("nothing was streamed") != 1 {
		t.Fatalf("starts %d, reports %q", st.count(), r.all())
	}
}

// Codex exits while the thread can't be subscribed yet: nothing streamed.
func TestFollowEndBeforeSubscribe(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := expect(t, cfg)
	th := userThread(threadB, cfg.Repo, s.launchedAt.Unix())
	d.SetThread(th)
	d.SetResumable(threadB, false)
	d.SetLoaded(threadB)
	st := &fakeStarter{}
	end := make(chan struct{})
	done := follow(t.Context(), cfg, s, st, end, fast)
	d.Broadcast(methodThreadStarted, started(th))
	waitFor(t, "a failed subscribe", func() bool { return len(requests(d, "thread/resume")) > 0 })
	close(end)
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	if st.count() != 0 || r.count("nothing was streamed") != 1 {
		t.Fatalf("starts %d, reports %q", st.count(), r.all())
	}
}

// A lost connection is reported and returned; the session is stopped, not
// ended.
func TestFollowConnectionLost(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	d.SetLoaded(threadA)
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	st := &fakeStarter{}
	done := follow(t.Context(), cfg, s, st, nil, fast)
	waitFor(t, "the stream", func() bool { return st.count() == 1 })
	d.DropAll()
	if err := result(t, done); err == nil {
		t.Fatal("no error after the connection was lost")
	}
	_, sess := st.first()
	if calls := sess.log(); calls != callsStopped {
		t.Fatalf("session calls = %s", calls)
	}
	if r.count("lost the connection") != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}

// A thread that never becomes subscribable: the limit is reported and
// returned.
func TestFollowReadyLimit(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	d.SetLoaded(threadA)
	d.SetResumable(threadA, false)
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	timing := fast
	timing.readyLimit = 200 * time.Millisecond
	st := &fakeStarter{}
	err = result(t, follow(t.Context(), cfg, s, st, nil, timing))
	if err == nil || !strings.Contains(err.Error(), "could not be followed") {
		t.Fatalf("err = %v", err)
	}
	if st.count() != 0 || r.count("could not be followed") != 1 {
		t.Fatalf("starts %d, reports %q", st.count(), r.all())
	}
}

// thread/closed ends the session like Codex exiting.
func TestFollowThreadClosed(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	d.SetLoaded(threadA)
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	st := &fakeStarter{}
	done := follow(t.Context(), cfg, s, st, nil, fast)
	waitFor(t, "the stream", func() bool { return st.count() == 1 })
	waitFor(t, "the history", func() bool { return len(requests(d, "thread/turns/list")) > 0 })
	d.ToSubscribers(threadA, "thread/closed", map[string]any{fieldThreadID: threadA})
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	_, sess := st.first()
	if calls := sess.log(); calls != callsEnded {
		t.Fatalf("session calls = %s", calls)
	}
}

// A slow history page doesn't stop notifications being handled: a later
// session in the folder is reported while the page is still being read.
func TestFollowSlowHistoryKeepsListening(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := expect(t, cfg)
	now := s.launchedAt.Unix()
	th := userThread(threadB, cfg.Repo, now)
	d.SetThread(th)
	d.SetLoaded(threadB)
	release := make(chan struct{})
	d.OnRequest("thread/turns/list", func(json.RawMessage) []codextest.Notification {
		<-release
		return nil
	})
	st := &fakeStarter{}
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, nil, fast)
	d.Broadcast(methodThreadStarted, started(th))
	waitFor(t, "the history request", func() bool { return len(requests(d, "thread/turns/list")) > 0 })
	d.Broadcast(methodThreadStarted, started(userThread(threadC, cfg.Repo, now)))
	waitFor(t, "the later session reported", func() bool { return r.count(threadC) == 1 })
	close(release)
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestFollowNeedsASession(t *testing.T) {
	t.Parallel()
	err := followWith(t.Context(), Config{Repo: t.TempDir()}, Session{}, &fakeStarter{}, nil, fast)
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

// attached is a loaded thread of the checkout, located for attach.
func attached(t *testing.T, d *codextest.Daemon, cfg Config) Session {
	t.Helper()
	d.SetThread(userThread(threadA, cfg.Repo, 100))
	d.SetLoaded(threadA)
	s, err := Locate(t.Context(), cfg, threadA, false)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// streaming waits until Follow streams and has asked for the history.
func streaming(t *testing.T, d *codextest.Daemon, st *fakeStarter) {
	t.Helper()
	waitFor(t, "the stream", func() bool { return st.count() == 1 })
	waitFor(t, "the history", func() bool { return len(requests(d, "thread/turns/list")) > 0 })
}

// logged reports whether the log has an entry described as want.
func logged(t *testing.T, repo, want string) bool {
	t.Helper()
	for _, e := range readLog(t, repo, threadA) {
		if describe(e) == want {
			return true
		}
	}
	return false
}

func TestFollowSettingsModel(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	st := &fakeStarter{}
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, nil, fast)
	streaming(t, d, st)
	d.ToSubscribers(threadA, "thread/settings/updated",
		map[string]any{fieldThreadID: threadA, "threadSettings": map[string]any{keyModel: "gpt-other", "reasoningEffort": "high"}})
	waitFor(t, "the model line", func() bool { return logged(t, cfg.Repo, "model gpt-other") })
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
}

// Cancelled while waiting to subscribe, Follow returns nil, every time.
func TestFollowCancelDuringSubscribe(t *testing.T) {
	t.Parallel()
	for range 10 {
		d, cfg, _ := setup(t)
		s := attached(t, d, cfg)
		d.SetResumable(threadA, false)
		ctx, cancel := context.WithCancel(t.Context())
		done := follow(ctx, cfg, s, &fakeStarter{}, nil, fast)
		waitFor(t, "a failed subscribe", func() bool { return len(requests(d, "thread/resume")) > 0 })
		cancel()
		if err := result(t, done); err != nil {
			t.Fatalf("cancelled Follow returned %v", err)
		}
	}
}

// Codex exits while the history is still being read: the end waits for it,
// and the session ends with its history in.
func TestFollowEndWaitsForHistory(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	d.SetHistory(threadA, []json.RawMessage{turn(t, "t1", statusCompleted, userMsg("u1", "hi"))})
	release := make(chan struct{})
	d.OnRequest("thread/turns/list", func(json.RawMessage) []codextest.Notification {
		<-release
		return nil
	})
	st := &fakeStarter{}
	end := make(chan struct{})
	done := follow(t.Context(), cfg, s, st, end, fast)
	streaming(t, d, st)
	close(end)
	time.Sleep(fast.endSettleMax + 200*time.Millisecond)
	_, sess := st.first()
	if calls := sess.log(); calls != "" {
		t.Fatalf("session calls before the history = %s", calls)
	}
	close(release)
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	if calls := sess.log(); calls != callsEnded {
		t.Fatalf("session calls = %s", calls)
	}
	if !logged(t, cfg.Repo, historyU1) {
		t.Fatal("the history was not logged before the end")
	}
}

// History that never comes: the stream stops without ending, with an error.
func TestFollowEndHistoryTimeout(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := attached(t, d, cfg)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	d.OnRequest("thread/turns/list", func(json.RawMessage) []codextest.Notification {
		<-release
		return nil
	})
	st := &fakeStarter{}
	end := make(chan struct{})
	timing := fast
	timing.historyWait = 300 * time.Millisecond
	done := follow(t.Context(), cfg, s, st, end, timing)
	streaming(t, d, st)
	close(end)
	if err := result(t, done); err == nil || !strings.Contains(err.Error(), "history") {
		t.Fatalf("err = %v", err)
	}
	_, sess := st.first()
	if calls := sess.log(); calls != callsStopped {
		t.Fatalf("session calls = %s", calls)
	}
	if r.count("history wasn't read") != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}

// failingStarter can't start streams.
type failingStarter struct{}

func (failingStarter) Start(context.Context, sessionsource.Transcript) (sessionsource.Session, error) {
	return nil, errors.New("no credentials")
}

func TestFollowStartFails(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := attached(t, d, cfg)
	err := result(t, follow(t.Context(), cfg, s, failingStarter{}, nil, fast))
	if err == nil || !strings.Contains(err.Error(), "no credentials") {
		t.Fatalf("err = %v", err)
	}
	if r.count("no credentials") != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}

// A command's output deltas are written before its completion.
func TestFollowOutputBeforeCompletion(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	st := &fakeStarter{}
	timing := fast
	timing.flush = time.Hour // only the completion writes them
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, nil, timing)
	streaming(t, d, st)
	d.ToSubscribers(threadA, methodItemStarted, notif(methodItemStarted, threadA, command("c1", statusInProgress, "")).Params)
	d.ToSubscribers(threadA, "item/commandExecution/outputDelta", map[string]any{fieldThreadID: threadA, keyItemID: "c1", keyDelta: "a\n"})
	d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, command("c1", statusCompleted, "a\n")).Params)
	waitFor(t, "the completion", func() bool { return logged(t, cfg.Repo, "item/completed c1") })
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range readLog(t, cfg.Repo, threadA) {
		got = append(got, describe(e))
	}
	want := []string{"model " + testModel, "item/started c1", "output c1", "item/completed c1"}
	if !slices.Equal(got, want) {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

// An item whose line would be over the limit is reported, not logged.
func TestFollowOversizedItem(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := attached(t, d, cfg)
	st := &fakeStarter{}
	timing := fast
	timing.maxLine = 4096
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, nil, timing)
	streaming(t, d, st)
	d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, agent("big", strings.Repeat("x", 8192))).Params)
	d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, agent("small", "ok")).Params)
	waitFor(t, "the small item", func() bool { return logged(t, cfg.Repo, "item/completed small") })
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	if logged(t, cfg.Repo, "item/completed big") || r.count("item big is too large") != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}

// Following the same thread again logs no item twice and no repeated
// model line.
func TestFollowRerunNoDuplicates(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	d.SetHistory(threadA, []json.RawMessage{turn(t, "t1", statusCompleted, userMsg("u1", "hi"), agent("m1", "Hello"))})
	for range 2 {
		st := &fakeStarter{}
		ctx, cancel := context.WithCancel(t.Context())
		done := follow(ctx, cfg, s, st, nil, fast)
		streaming(t, d, st)
		waitFor(t, "the history", func() bool { return logged(t, cfg.Repo, historyM1) })
		d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, agent("m1", "Hello")).Params)
		time.Sleep(50 * time.Millisecond)
		cancel()
		if err := result(t, done); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for _, e := range readLog(t, cfg.Repo, threadA) {
		got = append(got, describe(e))
	}
	want := []string{"model " + testModel, historyU1, historyM1}
	if !slices.Equal(got, want) {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

// thread/closed before the stream starts: the session ends once it does.
func TestFollowClosedBeforeStart(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	d.SetResumable(threadA, false)
	st := &fakeStarter{}
	done := follow(t.Context(), cfg, s, st, nil, fast)
	waitFor(t, "a failed subscribe", func() bool { return len(requests(d, "thread/resume")) > 0 })
	d.Broadcast("thread/closed", map[string]any{fieldThreadID: threadA})
	time.Sleep(50 * time.Millisecond)
	d.SetResumable(threadA, true)
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	_, sess := st.first()
	if calls := sess.log(); calls != callsEnded {
		t.Fatalf("session calls = %s", calls)
	}
}

// A failure writes the pending deltas first.
func TestFollowFailWritesDeltas(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	st := &fakeStarter{}
	timing := fast
	timing.flush = time.Hour
	done := follow(t.Context(), cfg, s, st, nil, timing)
	streaming(t, d, st)
	d.ToSubscribers(threadA, methodItemStarted, notif(methodItemStarted, threadA, agent("m1", "")).Params)
	d.ToSubscribers(threadA, "item/agentMessage/delta", map[string]any{fieldThreadID: threadA, keyItemID: "m1", keyDelta: "Hi"})
	waitFor(t, "m1 started", func() bool { return logged(t, cfg.Repo, "item/started m1") })
	time.Sleep(50 * time.Millisecond) // the delta is queued after the start
	d.DropAll()
	if err := result(t, done); err == nil {
		t.Fatal("no error after the connection was lost")
	}
	if !logged(t, cfg.Repo, "text m1") {
		t.Fatal("the pending delta was not written")
	}
}

// Cancelled during the final flush: reported as stopped, not given up.
func TestFollowStoppedDuringFlush(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := attached(t, d, cfg)
	st := &fakeStarter{hang: make(chan struct{})}
	end := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, end, fast)
	streaming(t, d, st)
	close(end)
	_, sess := st.first()
	waitFor(t, "the final flush", func() bool { return strings.Contains(sess.log(), "flush") })
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	if r.count("Stopped sending the last events") != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}

// Cancelled before it starts, Follow returns nil.
func TestFollowCancelledBeforeDial(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := followWith(ctx, cfg, s, &fakeStarter{}, nil, fast); err != nil {
		t.Fatalf("err = %v", err)
	}
}

// tokenUsage is a thread/tokenUsage/updated notification's params.
func tokenUsage(thread string, total, last int64) map[string]any {
	b := func(n int64) map[string]any {
		return map[string]any{keyInputTokens: n, keyCachedTokens: 0, keyOutputTokens: n / 10, keyReasoningTokens: 0, keyTotalTokens: n + n/10}
	}
	return map[string]any{fieldThreadID: thread, keyTurnID: "t1", "tokenUsage": map[string]any{"total": b(total), "last": b(last), "modelContextWindow": 1000}}
}

// Usage updates are logged in order with the items: held while the history
// is read, a repeat dropped, and not logged again by a rerun.
func TestFollowUsage(t *testing.T) {
	t.Parallel()
	d, cfg, _ := setup(t)
	s := attached(t, d, cfg)
	d.SetHistory(threadA, []json.RawMessage{turn(t, "t1", statusCompleted, userMsg("u1", "hi"), agent("m1", "Hello"))})
	run := func(resent int64) {
		d.OnRequest("thread/resume", func(json.RawMessage) []codextest.Notification {
			// Sent while subscribing: held until the history is in.
			return []codextest.Notification{{Method: "thread/tokenUsage/updated", Params: tokenUsage(threadA, resent, 100)}}
		})
		st := &fakeStarter{}
		ctx, cancel := context.WithCancel(t.Context())
		done := follow(ctx, cfg, s, st, nil, fast)
		streaming(t, d, st)
		waitFor(t, "the held usage", func() bool {
			return slices.ContainsFunc(readLog(t, cfg.Repo, threadA), func(e logEntry) bool { return e.Op == opUsage })
		})
		d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, agent("m2", "Bye")).Params)
		d.ToSubscribers(threadA, "thread/tokenUsage/updated", tokenUsage(threadA, 150, 50))
		d.ToSubscribers(threadA, "thread/tokenUsage/updated", tokenUsage(threadA, 150, 50)) // a repeat
		waitFor(t, "m2", func() bool { return logged(t, cfg.Repo, completedM2) })
		time.Sleep(50 * time.Millisecond)
		cancel()
		if err := result(t, done); err != nil {
			t.Fatal(err)
		}
	}
	run(100)
	run(150) // the rerun's resume sends the latest update again; m2 and its usage are logged already
	var got []string
	for _, e := range readLog(t, cfg.Repo, threadA) {
		if e.Op == opUsage {
			got = append(got, "usage "+compactJSON(e.Total))
			continue
		}
		got = append(got, describe(e))
	}
	u := func(n int64) string {
		return fmt.Sprintf(`usage {"cachedInputTokens":0,"inputTokens":%d,"outputTokens":%d,"reasoningOutputTokens":0,"totalTokens":%d}`, n, n/10, n+n/10)
	}
	want := []string{"model " + testModel, historyU1, historyM1, u(100), completedM2, u(150)}
	if !slices.Equal(got, want) {
		t.Fatalf("log:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Items the CLI's mapping can't read are counted and reported (the first at
// once, the total at the end); reasoning, readable but not shown, isn't.
func TestFollowReportsUnreadableItems(t *testing.T) {
	t.Parallel()
	d, cfg, r := setup(t)
	s := attached(t, d, cfg)
	badCommand := map[string]any{keyType: "commandExecution", "id": "x1", "command": 123} // command isn't a string
	noID := map[string]any{keyType: "agentMessage", "text": "lost"}
	d.SetHistory(threadA, []json.RawMessage{turn(t, "t1", statusCompleted, userMsg("u1", "hi"), badCommand, noID, reasoning("r1"))})
	st := &fakeStarter{}
	ctx, cancel := context.WithCancel(t.Context())
	done := follow(ctx, cfg, s, st, nil, fast)
	streaming(t, d, st)
	waitFor(t, "the first report", func() bool { return r.count("an item couldn't be read") == 1 })
	d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, map[string]any{keyType: "fileChange", "id": "x2", "changes": "nope"}).Params)
	d.ToSubscribers(threadA, methodItemCompleted, notif(methodItemCompleted, threadA, agent("m2", "fine")).Params)
	waitFor(t, "m2", func() bool { return logged(t, cfg.Repo, "item/completed m2") })
	cancel()
	if err := result(t, done); err != nil {
		t.Fatal(err)
	}
	if r.count("an item couldn't be read") != 1 || r.count("3 items couldn't be read and aren't shown") != 1 {
		t.Fatalf("reports: %q", r.all())
	}
}
