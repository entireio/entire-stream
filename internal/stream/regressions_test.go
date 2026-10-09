package stream

// Regression tests for implementation review v1 (docs/reviews/
// session-streaming-review-v1.md), converted from its reproducers.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// SS-003: concurrent starts of the same session leave exactly one owner,
// whose socket stays reachable after the loser gives up.
func TestConcurrentStartsHaveExactlyOneOwner(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	ref := Ref{Provider: providerClaude, ID: "s1"}
	path := mustSocketPath(t, ref)
	for attempt := range 200 {
		const n = 4
		gate := make(chan struct{})
		var wg sync.WaitGroup
		owners := make(chan *control, n)
		for range n {
			wg.Go(func() {
				<-gate
				if c, err := listenControl(ref); err == nil {
					owners <- c
				} else if !strings.Contains(err.Error(), "already being streamed") {
					t.Errorf("attempt %d: unexpected error %v", attempt, err)
				}
			})
		}
		close(gate)
		wg.Wait()
		close(owners)
		var got []*control
		for c := range owners {
			got = append(got, c)
		}
		if len(got) != 1 {
			for _, c := range got {
				c.close()
			}
			t.Fatalf("attempt %d: %d owners, want exactly 1", attempt+1, len(got))
		}
		if _, err := ask(path, controlRequest{Op: "ping"}, time.Second); err != nil {
			t.Fatalf("attempt %d: the owner's socket is gone after the losers exited: %v", attempt+1, err)
		}
		if attempt%50 == 0 { // stop reaches the surviving owner
			if err := Stop(io.Discard, ref); err != nil {
				t.Fatal(err)
			}
			select {
			case <-got[0].stop:
			case <-time.After(time.Second):
				t.Fatal("stop did not reach the owner")
			}
		}
		got[0].close()
	}
}

// SS-003: an entry whose owner is gone is reclaimed; a live owner's is not
// removed by a failed stop.
func TestStaleEntryRecoveryKeepsLiveOwners(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	ref := Ref{Provider: "codex", ID: "t1"}
	path := mustSocketPath(t, ref)
	// A crashed owner: socket file left behind, lock not held.
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Stop(io.Discard, ref); err == nil || !strings.Contains(err.Error(), "no running stream") {
		t.Fatalf("stale stop: %v", err)
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("stale socket not cleaned up")
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := listenControl(ref)
	if err != nil {
		t.Fatalf("stale entry not reclaimed: %v", err)
	}
	defer c.close()
	// A live owner that does not answer (e.g. busy) keeps its socket.
	_ = c.ln.Close()
	if err := Stop(io.Discard, ref); err == nil || strings.Contains(err.Error(), "no running stream") {
		t.Fatalf("stop of an unresponsive live owner: %v", err)
	}
	if _, err := listenControl(ref); err == nil {
		t.Fatal("a second owner was admitted while the first holds the lock")
	}
}

func hookJSON(event, prompt string, extra map[string]any) json.RawMessage {
	m := map[string]any{"hook_event_name": event, "session_id": "s1", "prompt_id": prompt, "prompt": "prompt " + prompt}
	maps.Copy(m, extra)
	return encodeJSON(m)
}

// claudeRun runs a Claude source over a temporary transcript, collecting
// what it emits.
type claudeRun struct {
	path  string
	hooks chan json.RawMessage
	st    *Status
	mu    sync.Mutex
	recs  []Record
	done  chan error
	stop  context.CancelFunc
}

func startClaude(t *testing.T, before string, queued ...json.RawMessage) *claudeRun {
	t.Helper()
	c := &claudeRun{path: filepath.Join(t.TempDir(), "s1.jsonl"), hooks: make(chan json.RawMessage, 16), st: newStatus(providerClaude, "s1"), done: make(chan error, 1)}
	appendFile(t, c.path, before)
	for _, h := range queued { // delivered while the stream was still being set up
		c.hooks <- h
	}
	src := &claudeSource{id: "s1", transcript: c.path, hooks: c.hooks}
	ctx, cancel := context.WithCancel(context.Background())
	c.stop = cancel
	t.Cleanup(cancel)
	go func() {
		c.done <- src.run(ctx, c.st, func(r Record) { c.mu.Lock(); c.recs = append(c.recs, r); c.mu.Unlock() })
	}()
	waitUntil(t, func() bool { return c.st.Snapshot().Stream == StreamWaiting })
	return c
}

func (c *claudeRun) records(kind string) []Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []Record
	for _, r := range c.recs {
		if kind == "" || r.Kind == kind {
			out = append(out, r)
		}
	}
	return out
}

func waitUntil(t *testing.T, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(6 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("condition not reached")
}

// SS-002: a prompt hook queued before the boundary neither blocks the next
// turn nor uploads the old prompt.
func TestQueuedPreBoundaryPromptDoesNotBlockNextTurn(t *testing.T) {
	c := startClaude(t, line("user", "old", "already in the transcript"), hookJSON("UserPromptSubmit", "old", nil))
	if s := c.st.Snapshot().Stream; s != StreamWaiting {
		t.Fatalf("pre-boundary hook admitted: stream %s", s)
	}
	appendFile(t, c.path, line("user", "new", "eligible new prompt")+line("assistant", "", "eligible answer"))
	c.hooks <- hookJSON("UserPromptSubmit", "new", nil)
	c.hooks <- hookJSON("Stop", "new", nil)
	waitUntil(t, func() bool { return len(c.records("claude.hook")) == 2 })
	tr := c.records("claude.transcript")
	if len(tr) != 2 || tr[0].Preview != "eligible new prompt" || tr[1].Preview != "eligible answer" {
		t.Fatalf("transcript records: %v", previews(tr))
	}
	for _, r := range c.records("") {
		if strings.Contains(string(r.Payload), `"old"`) || strings.Contains(string(r.Payload), "already in the transcript") {
			t.Fatalf("pre-boundary content uploaded: %s", r.Payload)
		}
	}
}

// SS-002: a prompt whose record never appears (e.g. written before the
// boundary) does not hold forwarding back from the next turn.
func TestUnmatchedPromptDoesNotBlockLaterTurns(t *testing.T) {
	c := startClaude(t, "")
	c.hooks <- hookJSON("UserPromptSubmit", "lost", nil) // its record is never written
	waitUntil(t, func() bool { return c.st.Snapshot().Stream == StreamStreaming })
	appendFile(t, c.path, line("user", "next", "next prompt")+line("assistant", "", "next answer"))
	c.hooks <- hookJSON("UserPromptSubmit", "next", nil)
	c.hooks <- hookJSON("Stop", "next", nil)
	waitUntil(t, func() bool { return len(c.records("claude.transcript")) == 2 })
	if got := previews(c.records("claude.transcript")); got[0] != "next prompt" || got[1] != "next answer" {
		t.Fatalf("transcript records: %v", got)
	}
}

// SS-006: terminal hooks of an earlier turn change neither the local state
// nor what is forwarded; the matching ones still end the turn.
func TestStaleTerminalHooksAreIgnored(t *testing.T) {
	c := startClaude(t, "")
	appendFile(t, c.path, line("user", "current", "current prompt"))
	c.hooks <- hookJSON("UserPromptSubmit", "current", nil)
	waitUntil(t, func() bool { return c.st.Snapshot().Stream == StreamStreaming })
	for _, h := range []json.RawMessage{
		hookJSON("Stop", "previous", nil),
		hookJSON("StopFailure", "previous", nil),
		hookJSON("Notification", "previous", map[string]any{"notification_type": "idle_prompt"}),
	} {
		c.hooks <- h
	}
	c.hooks <- hookJSON("PostToolBatch", "current", nil) // a marker after the stale ones
	waitUntil(t, func() bool { return len(c.records("claude.hook")) == 2 })
	if got := c.st.Snapshot().Session; got != "turn active" {
		t.Fatalf("stale hook overwrote the current turn: %q", got)
	}
	for _, r := range c.records("claude.hook") {
		if strings.Contains(string(r.Payload), `"previous"`) {
			t.Fatalf("stale hook forwarded: %s", r.Payload)
		}
	}
	c.hooks <- hookJSON("Stop", "current", nil)
	waitUntil(t, func() bool { return c.st.Snapshot().Session == "idle" && len(c.records("claude.hook")) == 3 })
}

// SS-004: at a terminal hook (Stop or SessionEnd) a final record completed
// within the settle bound is delivered before the hook; one still unfinished
// at the deadline fails the stream without forwarding the hook.
func TestFinalTranscriptRecordAtTerminalHook(t *testing.T) {
	answer := line("assistant", "", "final answer")
	for _, event := range []string{hookStop, hookSessionEnd} {
		for _, tc := range []struct {
			name      string
			late      string // written after the terminal hook
			lateAfter time.Duration
			wantErr   bool
			maxTime   time.Duration
		}{
			{"complete, settles after the quiet interval", "", 0, false, 1500 * time.Millisecond},
			{"completed within the bound", answer[len(answer)/2:], 300 * time.Millisecond, false, 2 * time.Second},
			{"completed late in the bound", answer[len(answer)/2:], claudeSettleMax - time.Second, false, claudeSettleMax + time.Second},
			{"still incomplete at the deadline", "", 0, true, claudeSettleMax + 2*time.Second},
		} {
			t.Run(event+"/"+tc.name, func(t *testing.T) {
				c := startClaude(t, "")
				body := answer
				if tc.late != "" || tc.wantErr {
					body = answer[:len(answer)/2]
				}
				appendFile(t, c.path, line("user", "p", "prompt")+body)
				c.hooks <- hookJSON("UserPromptSubmit", "p", nil)
				waitUntil(t, func() bool { return c.st.Snapshot().Stream == StreamStreaming })
				start := time.Now()
				c.hooks <- hookJSON(event, "p", nil)
				if tc.late != "" {
					time.Sleep(tc.lateAfter)
					appendFile(t, c.path, tc.late)
				}
				var err error
				ended := make(chan struct{})
				go func() {
					// Stop leaves the source running: done once the hook is out.
					for len(c.records("claude.hook")) < 2 {
						time.Sleep(10 * time.Millisecond)
					}
					close(ended)
				}()
				select {
				case err = <-c.done:
				case <-ended:
					if event == hookSessionEnd {
						err = <-c.done
					}
				case <-time.After(tc.maxTime):
					t.Fatalf("neither ended nor failed after %s", tc.maxTime)
				}
				if tc.wantErr {
					if took := time.Since(start); took < claudeSettleMax {
						t.Fatalf("gave up after %s, before the %s settle bound", took, claudeSettleMax)
					}
					if err == nil || errors.Is(err, errSourceEnded) || !strings.Contains(err.Error(), "incomplete") {
						t.Fatalf("unfinished final record accepted: %v", err)
					}
					if n := len(c.records("claude.hook")); n != 1 {
						t.Fatalf("terminal hook forwarded with an unfinished record (%d hooks)", n)
					}
					if s := c.st.Snapshot().Session; event == hookStop && s != sessionIdle {
						t.Fatalf("session %q", s)
					}
					return
				}
				if event == hookSessionEnd && !errors.Is(err, errSourceEnded) || event == hookStop && err != nil {
					t.Fatalf("err = %v", err)
				}
				all := c.records("")
				if got := previews(c.records("claude.transcript")); len(got) != 2 || got[1] != "final answer" {
					t.Fatalf("records %v", got)
				}
				if last := all[len(all)-1]; last.Label != "hook "+event {
					t.Fatalf("terminal hook not last: %v", previews(all))
				}
			})
		}
	}
}

// SS-004: an unfinished line from before attachment is not eligible content,
// so it does not fail an otherwise complete turn.
func TestPreAttachmentPartialLineIsNotIncompleteDelivery(t *testing.T) {
	c := startClaude(t, line("user", "old", "old prompt")+`{"type":"assistant","sessionId":"s1","message":{"content":`)
	c.hooks <- hookJSON("UserPromptSubmit", "next", nil) // its record has not appeared
	c.hooks <- hookJSON("Stop", "next", nil)
	waitUntil(t, func() bool { return len(c.records("claude.hook")) == 2 })
	select {
	case err := <-c.done:
		t.Fatalf("source ended: %v", err)
	default:
	}
	if tr := c.records("claude.transcript"); len(tr) != 0 {
		t.Fatalf("pre-attachment content uploaded: %v", previews(tr))
	}
}

// SS-004: the first eligible record itself (before forwarding has started)
// is checked too: completed within the bound it is delivered before the
// terminal hook; still unfinished it fails without forwarding the hook.
func TestFirstEligibleRecordAtTerminalHook(t *testing.T) {
	user := line("user", "p1", "first prompt")
	for _, event := range []string{hookStop, hookSessionEnd} {
		for _, tc := range []struct {
			name    string
			late    bool // the rest of the record is written after the hook
			wantErr bool
		}{
			{"completed within the bound", true, false},
			{"still incomplete at the deadline", false, true},
		} {
			t.Run(event+"/"+tc.name, func(t *testing.T) {
				// An old line, partial at attach, completes first: only the
				// eligible record after it is unfinished.
				old := line("assistant", "", "old answer")
				c := startClaude(t, old[:10])
				appendFile(t, c.path, old[10:])
				c.hooks <- hookJSON("UserPromptSubmit", "p1", nil)
				waitUntil(t, func() bool { return len(c.records("claude.hook")) == 1 })
				appendFile(t, c.path, user[:len(user)/2])
				start := time.Now()
				c.hooks <- hookJSON(event, "p1", nil)
				if tc.late {
					time.Sleep(time.Second)
					appendFile(t, c.path, user[len(user)/2:])
				}
				if tc.wantErr {
					select {
					case err := <-c.done:
						if err == nil || errors.Is(err, errSourceEnded) || !strings.Contains(err.Error(), "incomplete") {
							t.Fatalf("unfinished first record accepted: %v", err)
						}
						if took := time.Since(start); took < claudeSettleMax {
							t.Fatalf("gave up after %s, before the %s settle bound", took, claudeSettleMax)
						}
					case <-time.After(claudeSettleMax + 2*time.Second):
						t.Fatal("not reported within the settle bound")
					}
					if n := len(c.records("claude.hook")); n != 1 {
						t.Fatalf("%s forwarded over an unfinished first record (%d hooks)", event, n)
					}
					return
				}
				waitUntil(t, func() bool { return len(c.records("claude.hook")) == 2 })
				all := c.records("")
				if got := previews(c.records("claude.transcript")); len(got) != 1 || got[0] != "first prompt" {
					t.Fatalf("records %v", got)
				}
				if last := all[len(all)-1]; last.Label != "hook "+event {
					t.Fatalf("terminal hook not last: %v", previews(all))
				}
			})
		}
	}
}

// SS-002: two prompts submitted after attachment before the first batch read
// (the first one interrupted: no Stop) are both delivered, once, in order.
func TestEarlierEligibleTurnSurvivesALaterPrompt(t *testing.T) {
	c := startClaude(t, "")
	c.hooks <- hookJSON("UserPromptSubmit", "p1", nil)
	waitUntil(t, func() bool { return len(c.records("claude.hook")) == 1 })
	appendFile(t, c.path, line("user", "p1", "first prompt")+line("assistant", "", "first answer"))
	c.hooks <- hookJSON("UserPromptSubmit", "p2", nil)
	appendFile(t, c.path, line("user", "p2", "second prompt")+line("assistant", "", "second answer"))
	c.hooks <- hookJSON("Stop", "p2", nil)
	waitUntil(t, func() bool { return len(c.records("claude.hook")) == 3 })
	want := "first prompt|first answer|second prompt|second answer"
	if got := strings.Join(previews(c.records("claude.transcript")), "|"); got != want {
		t.Fatalf("transcript %q, want %q", got, want)
	}
}

// SS-002 at the stream level: a turn begun while the ACP handshake is still
// in progress is excluded; the next turn reaches the server exactly once.
func TestPromptDuringACPSetupIsExcludedConsistently(t *testing.T) {
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	path := filepath.Join(t.TempDir(), "s1.jsonl")
	appendFile(t, path, "")
	recordDiscovery("s1", path, "/work", "SessionStart")
	inHandshake := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hs := slowServer(t, func(m string) int {
		if m == "initialize" {
			once.Do(func() { close(inHandshake); <-release })
		}
		return 0
	})
	ready := make(chan *Status, 1)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		done <- Run(ctx, Options{Ref: Ref{Provider: providerClaude, ID: "s1"}, Server: hs.URL + "/acp", Transcript: path}, func(st *Status) { ready <- st })
	}()
	st := <-ready
	<-inHandshake
	// Claude: the old prompt's hook (it reaches the control socket), then its record.
	Hook(strings.NewReader(string(hookJSON("UserPromptSubmit", "old", nil))))
	appendFile(t, path, line("user", "old", "prompt during setup")+claudeAnswer("m-old", "answer during setup"))
	close(release)
	waitUntil(t, func() bool { return st.Snapshot().Stream == StreamWaiting })
	appendFile(t, path, line("user", "new", "next prompt")+claudeAnswer("m-new", "next answer"))
	Hook(strings.NewReader(string(hookJSON("UserPromptSubmit", "new", nil))))
	Hook(strings.NewReader(string(hookJSON("Stop", "new", nil))))
	remote := st.Snapshot().RemoteID
	defer func() {
		if t.Failed() {
			v := st.Snapshot()
			t.Logf("status %s/%s sent=%d failed=%d err=%q recent=%+v", v.Stream, v.Session, v.Sent, v.Failed, v.LastError, v.Recent)
		}
	}()
	var tr struct {
		Messages []struct{ Role, Content string } `json:"messages"`
	}
	waitUntil(t, func() bool {
		getJSON(t, hs.URL+"/debug/transcript?session="+remote, &tr)
		return len(tr.Messages) == 2
	})
	time.Sleep(300 * time.Millisecond) // nothing more may follow
	getJSON(t, hs.URL+"/debug/transcript?session="+remote, &tr)
	if len(tr.Messages) != 2 || tr.Messages[0].Content != "next prompt" || tr.Messages[1].Content != "next answer" {
		t.Fatalf("server transcript: %+v", tr.Messages)
	}
	cancel()
	<-done
}

// claudeAnswer is an assistant transcript record in Claude's real shape.
func claudeAnswer(id, text string) string {
	return string(encodeJSON(map[string]any{fieldType: "assistant", "sessionId": "s1", "uuid": "u-" + id,
		fieldMessage: map[string]any{"id": id, "content": []any{map[string]any{fieldType: "text", "text": text}}}})) + "\n"
}

// naturalEnd streams one Claude turn that ends with SessionEnd through a
// server whose uploads go through before, and returns Run's result.
func naturalEnd(t *testing.T, before func(method string) int, stopAfter time.Duration) (View, *httptest.Server, time.Duration, error) {
	t.Helper()
	t.Setenv("ENTIRE_STREAM_RUN_DIR", shortTempDir(t))
	path := filepath.Join(t.TempDir(), "s1.jsonl")
	appendFile(t, path, "")
	recordDiscovery("s1", path, "/work", "SessionStart")
	hs := slowServer(t, before)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan *Status, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Ref: Ref{Provider: providerClaude, ID: "s1"}, Server: hs.URL + "/acp", Transcript: path}, func(st *Status) { ready <- st })
	}()
	st := <-ready
	waitUntil(t, func() bool { return st.Snapshot().Stream == StreamWaiting })
	appendFile(t, path, line("user", "p", "last user message")+claudeAnswer("m1", "last assistant answer"))
	Hook(strings.NewReader(string(hookJSON("UserPromptSubmit", "p", nil))))
	start := time.Now()
	Hook(strings.NewReader(string(hookJSON("SessionEnd", "p", nil))))
	if stopAfter > 0 {
		time.Sleep(stopAfter)
		cancel() // the operator stops while records are still queued
	}
	select {
	case err := <-done:
		return st.Snapshot(), hs, time.Since(start), err
	case <-time.After(40 * time.Second):
		t.Fatal("Run did not return")
	}
	return View{}, nil, 0, nil
}

func slowUpdates(d time.Duration) func(string) int {
	return func(m string) int {
		if m == "session/update" {
			time.Sleep(d)
		}
		return 0
	}
}

// SS-001: when the observed session ends by itself, the records already
// queued are still delivered to a slow but accepting server.
func TestNaturalEndDeliversQueuedFinalRecords(t *testing.T) {
	v, hs, _, err := naturalEnd(t, slowUpdates(400*time.Millisecond), 0)
	if err != nil || v.Stream != StreamStopped || v.Failed != 0 || v.Sent != 4 {
		t.Fatalf("err=%v stream=%s sent=%d failed=%d recent=%+v", err, v.Stream, v.Sent, v.Failed, v.Recent)
	}
	var tr struct {
		Messages []struct{ Role, Content string } `json:"messages"`
	}
	getJSON(t, hs.URL+"/debug/transcript?session="+v.RemoteID, &tr)
	if len(tr.Messages) != 2 || tr.Messages[1].Content != "last assistant answer" {
		t.Fatalf("server transcript: %+v", tr.Messages)
	}
}

// SS-001: final delivery that cannot complete — refused, or not within the
// bound — ends the stream as incomplete instead of a clean stop.
func TestNaturalEndReportsUndeliveredFinalRecords(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		n := 0
		var mu sync.Mutex
		v, _, _, err := naturalEnd(t, func(m string) int {
			mu.Lock()
			defer mu.Unlock()
			if m == "session/update" {
				if n++; n >= 3 { // the final answer and SessionEnd are refused
					return http.StatusInternalServerError
				}
			}
			return 0
		}, 0)
		if err == nil || !strings.Contains(err.Error(), "upload failed") || v.Stream != StreamError {
			t.Fatalf("err=%v stream=%s", err, v.Stream)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		old := finishTimeout
		finishTimeout = time.Second
		t.Cleanup(func() { finishTimeout = old })
		v, _, took, err := naturalEnd(t, slowUpdates(700*time.Millisecond), 0)
		if err == nil || !strings.Contains(err.Error(), "not delivered within") || v.Stream != StreamError {
			t.Fatalf("err=%v stream=%s", err, v.Stream)
		}
		// The settle wait, the bound, and the bounded close.
		if took > claudeSettleMax+finishTimeout+5*time.Second {
			t.Fatalf("took %s", took)
		}
	})
}

// SS-001: an explicit stop still discards queued records at once.
func TestOperatorStopStillDiscardsQueuedRecords(t *testing.T) {
	v, _, took, err := naturalEnd(t, slowUpdates(3*time.Second), 600*time.Millisecond)
	if err == nil {
		t.Fatal("a stop with records still queued must not report a clean finish")
	}
	dropped := false
	for _, e := range v.Recent {
		if e.State == "DROPPED" || e.State == "UNKNOWN" {
			dropped = true
		}
	}
	if !dropped || v.Sent == 4 || took > 5*time.Second {
		t.Fatalf("operator stop did not discard promptly: took %s sent=%d recent=%+v", took, v.Sent, v.Recent)
	}
}

func mustSocketPath(t *testing.T, ref Ref) string {
	t.Helper()
	p, err := socketPath(ref)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
