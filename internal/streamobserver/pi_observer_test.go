package streamobserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/acpdebug"
)

// startPiObserver runs the observer with a Pi store and a fake ACP server;
// it returns the receiver endpoint and the messages the server got.
func startPiObserver(t *testing.T) (endpoint string, s *sessionStore, messages chan string) {
	t.Helper()
	endpoint, s, messages, _ = startPiObserverReports(t)
	return endpoint, s, messages
}

// startPiObserverReports is startPiObserver that also returns the observer's reports.
func startPiObserverReports(t *testing.T) (endpoint string, s *sessionStore, messages, reports chan string) {
	t.Helper()
	repo := t.TempDir()
	piHome := t.TempDir()
	store, err := piStore(piHome, "", repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	messages = make(chan string, 256)
	reports = make(chan string, 256)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if strings.Contains(string(b), `"method":"initialize"`) {
			w.Header().Set("Acp-Connection-Id", "c1")
		}
		messages <- string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	ready := make(chan string, 1)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Repo: repo, ClaudeHome: t.TempDir(), PiHome: piHome, Server: server.URL, Ready: func(s string) { ready <- s }, Report: func(m string) {
			select {
			case reports <- m:
			default:
			}
		}})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case endpoint = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("not ready")
	}
	return endpoint, store, messages, reports
}

func piEvent(store *sessionStore, id, file, kind string) Event {
	return Event{Agent: agentPi, Repo: store.repo, SessionID: id, Transcript: file, Kind: kind}
}

func TestRunPiSession(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000002"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	// A preview arrives before the file has the message.
	p := piEvent(store, id, file, eventPreview)
	p.Preview = &Preview{Key: id + ":2", Kind: "message", Text: "partial"}
	if err := Forward(t.Context(), endpoint, p); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"preview":{"key":"`+id+`:2","kind":"message"}`)
	lines, err := os.ReadFile("testdata/pi/branch.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	all := strings.SplitAfter(string(lines), "\n")
	writeTest(t, file, strings.Join(all[:5], "")) // header, u1 a1 u2 a2
	waitMessage(t, messages, `"replaces":"`+id+`:4"`)
	// /tree to a1: the extension's Branch event drops u2 and a2 at once.
	b := piEvent(store, id, file, eventBranch)
	a1 := "a1"
	b.Leaf = &Leaf{New: &a1}
	if err := Forward(t.Context(), endpoint, b); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"drop":["u2","a2"]`)
}

// A tool's last preview handled after its result was read must not reopen it.
func TestRunPiLateToolPreview(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000001"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	lines, err := os.ReadFile("testdata/pi/basic.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	writeTest(t, file, string(lines))
	waitMessage(t, messages, `"replaces":"`+id+`:1760608804000"`)
	toolPreviewNotForwarded(t, endpoint, store, id, file, messages)
}

// toolPreviewNotForwarded sends a preview of tool call1 and checks it is
// never forwarded: previews of one batch are handled in any order, so the
// second marker, sent after the first arrived, is in a later batch.
func toolPreviewNotForwarded(t *testing.T, endpoint string, store *sessionStore, id, file string, messages chan string) {
	t.Helper()
	for i, pv := range []*Preview{
		{Key: "call1", Kind: previewTool, Partial: []byte(`"a.go"`)},
		{Key: id + ":9", Kind: contentThinking, Text: "next"},
		{Key: id + ":10", Kind: contentThinking, Text: "next"},
	} {
		p := piEvent(store, id, file, eventPreview)
		p.Preview = pv
		if err := Forward(t.Context(), endpoint, p); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			waitMessageWithout(t, messages, `"key":"`+pv.Key+`"`, `"key":"call1"`)
		}
	}
}

const piParentWithCall = `{"type":"session","version":3,"id":"P","timestamp":"t","cwd":"/repo"}
{"type":"message","id":"u1","parentId":null,"timestamp":"t","message":{"role":"user","content":"delegate","timestamp":1}}
{"type":"message","id":"a1","parentId":"u1","timestamp":"t","message":{"role":"assistant","content":[{"type":"toolCall","id":"call1","name":"subagent","arguments":{"agent":"scout","task":"find x"}}],"stopReason":"toolUse","timestamp":2}}
`

func childEvent(store *sessionStore, id, parent, kind string, seq int, message string) Event {
	e := Event{Agent: agentPi, Repo: store.repo, SessionID: id, Parent: parent, Kind: kind, Seq: seq}
	if message != "" {
		e.Message = []byte(message)
	}
	return e
}

func startParent(t *testing.T, endpoint string, store *sessionStore, messages chan string) (id, file string) {
	t.Helper()
	id = "0199a000-0000-7000-8000-00000000000a"
	file = filepath.Join(store.dir, "x_"+id+".jsonl")
	writeTest(t, file, piParentWithCall)
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"call1"`)
	return id, file
}

func TestRunPiSubagent(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	parent, file := startParent(t, endpoint, store, messages)
	child := "0199a000-0000-7000-8000-00000000000b"
	for _, e := range []Event{
		childEvent(store, child, parent, eventSessionStart, 0, ""),
		childEvent(store, child, parent, eventMessage, 1, `{"role":"user","content":[{"type":"text","text":"Task: find x"}],"timestamp":10}`),
		childEvent(store, child, parent, eventMessage, 2, `{"role":"assistant","content":[{"type":"text","text":"found"}],"stopReason":"stop","timestamp":11}`),
		childEvent(store, child, parent, eventSessionEnd, 2, ""),
	} {
		if err := Forward(t.Context(), endpoint, e); err != nil {
			t.Fatal(err)
		}
	}
	waitMessage(t, messages, `"name":"scout","sessionUpdate":"subagent_spawned","subagentSessionId":"`+child+`","task":"find x"`)
	waitMessage(t, messages, `"found"`)
	waitMessage(t, messages, `"state":"completed","subagentSessionId":"`+child+`"`)
	waitMessage(t, messages, `"session/close","params":{"sessionId":"`+child+`"}`)
	// A late message for the ended child, then the parent's tool result and
	// turn end, change nothing for the child: no new session, no second state
	// (the parent's children are settled before its turn end is sent).
	if err := Forward(t.Context(), endpoint, childEvent(store, child, parent, eventMessage, 3, `{"role":"assistant","content":[{"type":"text","text":"late"}],"stopReason":"stop","timestamp":12}`)); err != nil {
		t.Fatal(err)
	}
	appendTest(t, file, `{"type":"message","id":"r1","parentId":"a1","timestamp":"t","message":{"role":"toolResult","toolCallId":"call1","toolName":"subagent","content":[],"isError":false,"timestamp":3}}`+"\n")
	if err := Forward(t.Context(), endpoint, piEvent(store, parent, file, eventTurnEnd)); err != nil {
		t.Fatal(err)
	}
	waitMessageWithout(t, messages, `"sessionId":"`+parent+`","update":{"_meta":{"entire":{"turnEnd"`,
		`"sessionId":"`+child+`"`, `"subagent_state_update"`)
}

// The parent's session ending (Ctrl-C, quit) ends a matched child that is
// still running: cancelled on the parent, incomplete on the child.
func TestRunPiSubagentParentEnds(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	parent, file := startParent(t, endpoint, store, messages)
	child := "0199a000-0000-7000-8000-00000000000d"
	for _, e := range []Event{
		childEvent(store, child, parent, eventSessionStart, 0, ""),
		childEvent(store, child, parent, eventMessage, 1, `{"role":"user","content":"Task: find x","timestamp":10}`),
		piEvent(store, parent, file, eventSessionEnd),
	} {
		if err := Forward(t.Context(), endpoint, e); err != nil {
			t.Fatal(err)
		}
	}
	waitMessage(t, messages, `"subagentSessionId":"`+child+`","task":"find x","toolCallId":"call1"`)
	// The child is ended, and its state reaches the parent, before the parent closes.
	parentClose := `"session/close","params":{"sessionId":"` + parent + `"}`
	waitMessageWithout(t, messages, `"sessionId":"`+child+`","update":{"_meta":{"entire":{"incomplete":{"reason":"ended without reporting its end"}`, parentClose)
	waitMessageWithout(t, messages, `"state":"cancelled","subagentSessionId":"`+child+`"`, parentClose)
	waitMessage(t, messages, parentClose)
}

// waitMessageWithout waits like waitMessage, failing on any message before
// it that contains one of without.
func waitMessageWithout(t *testing.T, messages <-chan string, contains string, without ...string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case m := <-messages:
			for _, w := range without {
				if strings.Contains(m, w) {
					t.Fatalf("unexpected message containing %s: %s", w, m)
				}
			}
			if strings.Contains(m, contains) {
				return
			}
		case <-deadline.C:
			t.Fatalf("no message containing %s", contains)
		}
	}
}

// A missing message marks the child incomplete; a child that never reports
// its end is ended at the parent's turn end after its call's result.
func TestRunPiSubagentIncomplete(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	parent, file := startParent(t, endpoint, store, messages)
	child := "0199a000-0000-7000-8000-00000000000c"
	for _, e := range []Event{
		childEvent(store, child, parent, eventSessionStart, 0, ""),
		childEvent(store, child, parent, eventMessage, 1, `{"role":"user","content":"Task: find x","timestamp":10}`),
		childEvent(store, child, parent, eventMessage, 3, `{"role":"assistant","content":[{"type":"text","text":"late"}],"stopReason":"stop","timestamp":12}`),
	} {
		if err := Forward(t.Context(), endpoint, e); err != nil {
			t.Fatal(err)
		}
	}
	waitMessage(t, messages, `"incomplete":{"reason":"message 2 did not arrive"}`)
	// An unreadable message is skipped and reported; observation goes on.
	if err := Forward(t.Context(), endpoint, childEvent(store, child, parent, eventMessage, 4, "")); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"incomplete":{"reason":"message 4 could not be read"}`)
	// The call's result, then the parent's turn end (after the quiet window),
	// end a child that never reported its end.
	appendTest(t, file, `{"type":"message","id":"r1","parentId":"a1","timestamp":"t","message":{"role":"toolResult","toolCallId":"call1","toolName":"subagent","content":[],"isError":true,"timestamp":3}}`+"\n")
	if err := Forward(t.Context(), endpoint, piEvent(store, parent, file, eventTurnEnd)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"incomplete":{"reason":"ended without reporting its end"}`)
	waitMessage(t, messages, `"state":"cancelled","subagentSessionId":"`+child+`"`)
}

// appendTest appends without truncating: a reader must never see the file shrink.
func appendTest(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

// A child's first message can drain a parent whose turn end is already due:
// the parent's end then ends the child, and linking must stop there (no
// spawn after its state, nothing posted after its close).
func TestPiChildEndedWhileLinking(t *testing.T) {
	t.Parallel()
	url, messages := fakeACP(t)
	store := testPiStore(t)
	o := handleObserver(t, url, store, nil)
	ctx := t.Context()
	parent := "0199a000-0000-7000-8000-00000000000a"
	file := filepath.Join(store.dir, "x_"+parent+".jsonl")
	writeTest(t, file, piParentWithCall)
	if err := o.handle(ctx, piEvent(store, parent, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	p := o.sessions[sessionKey(agentPi, parent)]
	if err := o.drain(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := o.handle(ctx, piEvent(store, parent, file, eventTurnEnd)); err != nil {
		t.Fatal(err)
	}
	p.endAfter = time.Now().Add(-time.Second) // past its quiet window, not read since
	child := "0199a000-0000-7000-8000-00000000000e"
	for _, e := range []Event{
		childEvent(store, child, parent, eventSessionStart, 0, ""),
		childEvent(store, child, parent, eventMessage, 1, `{"role":"user","content":"Task: something else","timestamp":10}`),
	} {
		if err := o.handle(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	close(messages)
	var stateSeen, closed bool
	for m := range messages {
		switch {
		case closed && strings.Contains(m, `"sessionId":"`+child+`"`):
			t.Fatalf("posted to the child after its close: %s", m)
		case stateSeen && strings.Contains(m, `"subagent_spawned"`):
			t.Fatalf("spawn after the child's state: %s", m)
		case strings.Contains(m, `"subagent_state_update"`):
			stateSeen = true
		case strings.Contains(m, `"session/close","params":{"sessionId":"`+child+`"}`):
			closed = true
		}
	}
	if !stateSeen || !closed {
		t.Fatalf("child not ended by its parent's turn end (state %v, close %v)", stateSeen, closed)
	}
}

// A top-level `pi --no-session` session has no file to stream: the observer
// says so, once (TestHookReceiverPi: the receiver accepts its events).
func TestPiSessionWithoutFileReported(t *testing.T) {
	repo := t.TempDir()
	store, err := piStore(t.TempDir(), "", repo)
	if err != nil {
		t.Fatal(err)
	}
	var reports []string
	o := &observer{cfg: Config{Repo: repo, Report: func(m string) { reports = append(reports, m) }}, stores: map[string]*sessionStore{agentPi: store}, sessions: map[string]*watched{}}
	for _, kind := range []string{eventSessionStart, eventTurnStart, eventTurnEnd} {
		if err := o.handle(t.Context(), Event{Agent: agentPi, Repo: repo, SessionID: "s1", Kind: kind}); err != nil {
			t.Fatal(err)
		}
	}
	if len(reports) != 1 || !strings.Contains(reports[0], "Pi session s1 has no session file") {
		t.Fatalf("reports = %q", reports)
	}
	if len(o.sessions) != 0 {
		t.Fatal("a session with no file was observed")
	}
}

// pi -p reports a failed turn's end and then its session end at once: the
// session end must not turn the failed turn into end_turn.
func TestRunPiFailedTurnThenSessionEnd(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000003"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	lines, err := os.ReadFile("testdata/pi/basic.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	writeTest(t, file, string(lines))
	turnEnd := piEvent(store, id, file, eventTurnEnd)
	turnEnd.Failed = true
	for _, e := range []Event{turnEnd, piEvent(store, id, file, eventSessionEnd)} {
		if err := Forward(t.Context(), endpoint, e); err != nil {
			t.Fatal(err)
		}
	}
	waitMessage(t, messages, `"turnEnd":{"stopReason":"error"}`)
}

// A tool preview that arrives before the call was read from the file is not
// forwarded: the server would see an update for an unannounced tool call.
func TestRunPiEarlyToolPreview(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000004"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	toolPreviewNotForwarded(t, endpoint, store, id, file, messages)
}

// A SessionEnd with failed means the extension lost events at exit: the
// session is marked incomplete and its turn still ends normally.
func TestRunPiLostEventsAtExit(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000005"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	lines, err := os.ReadFile("testdata/pi/basic.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	writeTest(t, file, string(lines))
	end := piEvent(store, id, file, eventSessionEnd)
	end.Failed = true
	if err := Forward(t.Context(), endpoint, end); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"incomplete":{"reason":"the extension could not send all its events"}`)
	waitMessageWithout(t, messages, `"turnEnd":{"stopReason":"end_turn"}`, `"stopReason":"error"`)
}

// Pi writes a new session's file only at its first answer: the first prompt
// (from TurnStart) is sent before that answer's preview, and not again when
// the file is read. Later prompts come from the file.
func TestRunPiFirstPromptBeforeFile(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000003"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	start := piEvent(store, id, file, eventTurnStart)
	start.Prompt = "one"
	if err := Forward(t.Context(), endpoint, start); err != nil {
		t.Fatal(err)
	}
	p := piEvent(store, id, file, eventPreview)
	p.Preview = &Preview{Key: id + ":2", Kind: previewMessage, Text: "partial"}
	if err := Forward(t.Context(), endpoint, p); err != nil {
		t.Fatal(err)
	}
	// The prompt is final (no preview marker) and comes first.
	waitMessageWithout(t, messages, `"text":"one"`, `"preview":`)
	waitMessage(t, messages, `"preview":{"key":"`+id+`:2"`)
	lines, err := os.ReadFile("testdata/pi/branch.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	all := strings.SplitAfter(string(lines), "\n")
	writeTest(t, file, strings.Join(all[:3], "")) // header, u1 ("one"), a1
	waitMessageWithout(t, messages, `"replaces":"`+id+`:2"`, `"text":"one"`)
	// A later turn: its prompt is in the file before its answer.
	start.Prompt = "two"
	if err := Forward(t.Context(), endpoint, start); err != nil {
		t.Fatal(err)
	}
	appendTest(t, file, strings.Join(all[3:5], "")) // u2 ("two"), a2
	waitMessageWithout(t, messages, `"entryId":"u2"`, `"entryId":"prompt"`)
	// /tree to before the first entry: the early prompt is dropped by the id it was sent with.
	b := piEvent(store, id, file, eventBranch)
	b.Leaf = &Leaf{}
	if err := Forward(t.Context(), endpoint, b); err != nil {
		t.Fatal(err)
	}
	waitMessageWithout(t, messages, `"drop":["prompt","a1","u2","a2"]`, `"text":"one"`, `"text":"two"`)
}

// A file-less subagent killed mid-turn (its tool still running) reports
// its end without a turn end: it was cancelled. One whose last answer
// stopped on toolUse but whose turn ended (tools that end the loop)
// completed.
func TestRunPiSubagentEndState(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		turnEnd bool
		want    string
	}{
		{"killed mid-turn", false, statusCancelled},
		{"ended after a terminating tool", true, statusCompleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			endpoint, store, messages := startPiObserver(t)
			parent, _ := startParent(t, endpoint, store, messages)
			child := "0199a000-0000-7000-8000-00000000000d"
			events := []Event{
				childEvent(store, child, parent, eventSessionStart, 0, ""),
				childEvent(store, child, parent, eventTurnStart, 0, ""),
				childEvent(store, child, parent, eventMessage, 1, `{"role":"user","content":"Task: find x","timestamp":10}`),
				childEvent(store, child, parent, eventMessage, 2, `{"role":"assistant","content":[{"type":"toolCall","id":"b1","name":"bash","arguments":{}}],"stopReason":"toolUse","timestamp":11}`),
			}
			if tc.turnEnd {
				events = append(events, childEvent(store, child, parent, eventTurnEnd, 0, ""))
			}
			events = append(events, childEvent(store, child, parent, eventSessionEnd, 2, ""))
			for _, e := range events {
				if err := Forward(t.Context(), endpoint, e); err != nil {
					t.Fatal(err)
				}
			}
			waitMessage(t, messages, `"state":"`+tc.want+`","subagentSessionId":"`+child+`"`)
		})
	}
}

// An answer stopped with Esc (stopReason aborted) ends the turn cancelled.
func TestRunPiAbortedTurnIsCancelled(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-000000000004"
	file := filepath.Join(store.dir, "x_"+id+".jsonl")
	writeTest(t, file, `{"type":"session","version":3,"id":"`+id+`","timestamp":"t","cwd":"/repo"}
{"type":"message","id":"u1","parentId":null,"timestamp":"t","message":{"role":"user","content":"go","timestamp":1}}
{"type":"message","id":"a1","parentId":"u1","timestamp":"t","message":{"role":"assistant","content":[{"type":"text","text":"par"}],"stopReason":"aborted","timestamp":2}}
`)
	for _, kind := range []string{eventSessionStart, eventTurnEnd} {
		if err := Forward(t.Context(), endpoint, piEvent(store, id, file, kind)); err != nil {
			t.Fatal(err)
		}
	}
	waitMessageWithout(t, messages, `"turnEnd":{"stopReason":"cancelled"}`, `"stopReason":"end_turn"`)
	// The next turn, with no new answer, is not the aborted one.
	for _, kind := range []string{eventTurnStart, eventTurnEnd} {
		if err := Forward(t.Context(), endpoint, piEvent(store, id, file, kind)); err != nil {
			t.Fatal(err)
		}
	}
	waitMessageWithout(t, messages, `"turnEnd":{"stopReason":"end_turn"}`, `"stopReason":"cancelled"`)
	// Quitting later closes the session without ending that turn again.
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionEnd)); err != nil {
		t.Fatal(err)
	}
	waitMessageWithout(t, messages, `"session/close"`, `"turnEnd"`)
}

// Pi's /reload (and a resume) ends the session in the old extension and
// starts it again in the new one, same id: it must keep streaming.
func TestRunPiReloadKeepsStreaming(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-0000000000f1"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	lines, err := os.ReadFile("testdata/pi/basic.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	writeTest(t, file, strings.Join(strings.SplitAfter(string(lines), "\n")[:4], "")) // up to a1
	for _, k := range []string{eventSessionStart, eventSessionEnd, eventSessionStart} {
		if err := Forward(t.Context(), endpoint, piEvent(store, id, file, k)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(endQuietWindow + 500*time.Millisecond)
	appendTest(t, file, `{"type":"message","id":"u9","parentId":"a1","message":{"role":"user","content":"after reload","timestamp":9}}`+"\n")
	waitMessageWithout(t, messages, "after reload", `"session/close"`)
}

// A session line over the read limit (Pi allows several 4.5 MB images per
// message) is skipped and reported; observation goes on, and the next
// entry, whose parent it is, doesn't move the branch.
func TestRunPiOversizedEntry(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	id := "0199a000-0000-7000-8000-0000000000f2"
	file := filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl")
	if err := Forward(t.Context(), endpoint, piEvent(store, id, file, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
	img := `{"type":"image","data":"` + strings.Repeat("A", maxLineBytes/2) + `","mimeType":"image/png"}`
	writeTest(t, file, `{"type":"session","version":3,"id":"`+id+`","cwd":"/repo"}`+"\n"+
		`{"type":"message","id":"u0","parentId":null,"message":{"role":"user","content":"before","timestamp":1}}`+"\n"+
		`{"type":"message","id":"u1","parentId":"u0","message":{"role":"user","content":[{"type":"text","text":"look"},`+img+`,`+img+`],"timestamp":2}}`+"\n"+
		`{"type":"message","id":"a1","parentId":"u1","message":{"role":"assistant","content":[{"type":"text","text":"after big"}],"stopReason":"stop","timestamp":3}}`+"\n")
	waitMessageWithout(t, messages, `"incomplete":{"reason":"a session entry over 4 MiB was skipped"}`, `"drop"`)
	waitMessageWithout(t, messages, "after big", `"drop"`)
}

// Closed sessions free their slot at the session limit.
func TestRunPiSessionLimit(t *testing.T) {
	t.Parallel()
	endpoint, store, messages := startPiObserver(t)
	event := func(i int, kind string) Event {
		id := fmt.Sprintf("0199a000-0000-7000-8000-%012d", i)
		return piEvent(store, id, filepath.Join(store.dir, "2026-10-16T10-00-00-000Z_"+id+".jsonl"), kind)
	}
	for i := range maxSessions {
		for _, kind := range []string{eventSessionStart, eventSessionEnd} {
			if err := Forward(t.Context(), endpoint, event(i, kind)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for range maxSessions {
		waitMessage(t, messages, `"session/close"`)
	}
	if err := Forward(t.Context(), endpoint, event(maxSessions, eventSessionStart)); err != nil {
		t.Fatal(err)
	}
	waitMessage(t, messages, `"0199a000-0000-7000-8000-0000000000`+strconv.Itoa(maxSessions)+`"`)
}

// fakeACP is an ACP endpoint that records every message it gets.
func fakeACP(t *testing.T) (url string, messages chan string) {
	t.Helper()
	messages = make(chan string, 512)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if strings.Contains(string(b), `"method":"initialize"`) {
			w.Header().Set("Acp-Connection-Id", "c1")
		}
		messages <- string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	return server.URL, messages
}

// handleObserver is an observer driven through handle, without Run's
// loop: the test decides when files are read and quiet windows end.
func handleObserver(t *testing.T, url string, store *sessionStore, reports *[]string) *observer {
	t.Helper()
	client, err := localClient(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	report := func(m string) {
		if reports != nil {
			*reports = append(*reports, m)
		}
	}
	return &observer{cfg: Config{Repo: store.repo, Report: report}, out: &sink{url: url, conn: "c1", client: client},
		stores: map[string]*sessionStore{agentPi: store}, sessions: map[string]*watched{}}
}

func testPiStore(t *testing.T) *sessionStore {
	t.Helper()
	store, err := piStore(t.TempDir(), "", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(store.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return store
}

func handleAll(t *testing.T, o *observer, events ...Event) {
	t.Helper()
	for _, e := range events {
		if err := o.handle(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
}

// endNow ends w's quiet window and reads it, sending a pending end.
func endNow(t *testing.T, o *observer, w *watched) {
	t.Helper()
	w.endAfter = time.Now().Add(-time.Second)
	if err := o.drain(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	if !w.ended && !w.fileless {
		if _, err := w.readChanges(t.Context(), o.out); err != nil {
			t.Fatal(err)
		}
	}
}

// sentSince returns the messages received so far (handle posts synchronously).
func sentSince(messages chan string) []string {
	var out []string
	for {
		select {
		case m := <-messages:
			out = append(out, m)
		default:
			return out
		}
	}
}

func count(messages []string, s string) int {
	n := 0
	for _, m := range messages {
		n += strings.Count(m, s)
	}
	return n
}

// testPiSession writes a Pi session file (basic.jsonl) and starts observing it.
func testPiSession(t *testing.T, o *observer, store *sessionStore, id string) (*watched, string) {
	t.Helper()
	file := filepath.Join(store.dir, "x_"+id+".jsonl")
	lines, err := os.ReadFile("testdata/pi/basic.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	writeTest(t, file, string(lines))
	handleAll(t, o, piEvent(store, id, file, eventSessionStart))
	w := o.sessions[sessionKey(agentPi, id)]
	if err := o.drain(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	return w, file
}

// A reload right after a turn's end (inside the quiet window) still sends
// that turn's end, once, and doesn't close the session.
func TestPiReloadAfterTurnEnd(t *testing.T) {
	t.Parallel()
	url, messages := fakeACP(t)
	store := testPiStore(t)
	o := handleObserver(t, url, store, nil)
	id := "0199a000-0000-7000-8000-000000000b02"
	w, file := testPiSession(t, o, store, id)
	ev := func(kind string) Event { return piEvent(store, id, file, kind) }
	sentSince(messages)
	handleAll(t, o, ev(eventTurnStart), ev(eventTurnEnd), ev(eventSessionEnd), ev(eventSessionStart))
	endNow(t, o, w)
	if got := sentSince(messages); count(got, `"turnEnd"`) != 1 || count(got, `"session/close"`) != 0 {
		t.Fatalf("reload after a turn end: %q", got)
	}
}

// A quick next prompt sends the previous turn's end at once; the new
// turn still owes its own end when the session then ends.
func TestPiQuickPromptThenSessionEnd(t *testing.T) {
	t.Parallel()
	url, messages := fakeACP(t)
	store := testPiStore(t)
	o := handleObserver(t, url, store, nil)
	id := "0199a000-0000-7000-8000-000000000b01"
	w, file := testPiSession(t, o, store, id)
	sentSince(messages)
	handleAll(t, o, piEvent(store, id, file, eventTurnEnd), piEvent(store, id, file, eventTurnStart), piEvent(store, id, file, eventSessionEnd))
	endNow(t, o, w)
	got := sentSince(messages)
	if n := count(got, `"turnEnd"`); n != 2 || count(got, `"session/close"`) != 1 {
		t.Fatalf("%d turn ends: %q", n, got)
	}
}

// With one folder for every checkout (--pi-session-dir), a session is
// observed once its file has a whole header naming this checkout.
func TestPiFlatSessionDir(t *testing.T) {
	t.Parallel()
	url, messages := fakeACP(t)
	repo := t.TempDir()
	store, err := piStore(t.TempDir(), t.TempDir(), repo)
	if err != nil {
		t.Fatal(err)
	}
	var reports []string
	o := handleObserver(t, url, store, &reports)
	id := "0199a000-0000-7000-8000-000000000c00"
	file := filepath.Join(store.dir, "x_"+id+".jsonl")
	header := `{"type":"session","version":3,"id":"h","cwd":` + strconv.Quote(repo) + `}`
	writeTest(t, file, header[:20])
	handleAll(t, o, piEvent(store, id, file, eventSessionStart)) // header still being written
	if len(o.sessions) != 0 || len(reports) != 0 {
		t.Fatalf("registered early: %q", reports)
	}
	writeTest(t, file, header+"\n")
	handleAll(t, o, piEvent(store, id, file, eventSessionStart))
	if len(o.sessions) != 1 {
		t.Fatalf("sessions %v", o.sessions)
	}
	waitMessage(t, messages, `"Pi (extension)"`)
}

// A closed session started again (Pi /reload after the close was sent, a
// resume) is announced again: the ACP server takes it as live, not as a
// closed session getting updates. An evicted session registered again is
// replayed from the start; the server keeps that replay out (no copies).
func TestPiReopenWithServer(t *testing.T) {
	t.Parallel()
	srv := acpdebug.New(acpdebug.Options{Out: io.Discard})
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	store := testPiStore(t)
	o := handleObserver(t, hs.URL+"/acp", store, nil)
	o.out.conn = ""
	if err := o.out.post(t.Context(), "", object{fieldJSONRPC: rpcVersion, "id": 1, fieldMethod: "initialize", fieldParams: object{"protocolVersion": 1}}); err != nil {
		t.Fatal(err)
	}
	type state struct {
		Status   string         `json:"status"`
		Warnings int            `json:"warnings"`
		Updates  map[string]int `json:"updates"`
	}
	server := func() state {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, hs.URL+"/debug/sessions", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := hs.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var all []state
		if err := json.NewDecoder(resp.Body).Decode(&all); err != nil || len(all) != 1 {
			t.Fatalf("sessions %v %v", all, err)
		}
		return all[0]
	}
	id := "0199a000-0000-7000-8000-000000000b07"
	w, file := testPiSession(t, o, store, id)
	ev := func(kind string) Event { return piEvent(store, id, file, kind) }
	handleAll(t, o, ev(eventSessionEnd))
	endNow(t, o, w)
	const closed = "closed"
	if s := server(); s.Status != closed {
		t.Fatalf("not closed: %+v", s)
	}
	handleAll(t, o, ev(eventSessionStart))
	appendTest(t, file, `{"type":"message","id":"u9","parentId":"a2","message":{"role":"user","content":"after reload","timestamp":9}}`+"\n")
	if err := o.drain(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	if s := server(); s.Status == closed || s.Warnings != 0 || s.Updates["user_message_chunk"] != 2 {
		t.Fatalf("reopened: %+v", s)
	}
	handleAll(t, o, ev(eventSessionEnd))
	endNow(t, o, w)
	if err := o.evictEnded(); err != nil {
		t.Fatal(err)
	}
	handleAll(t, o, ev(eventSessionStart))
	if err := o.drain(t.Context(), o.sessions[sessionKey(agentPi, id)]); err != nil {
		t.Fatal(err)
	}
	if s := server(); s.Status == closed || s.Warnings != 0 || s.Updates["user_message_chunk"] != 2 {
		t.Fatalf("registered again: %+v", s)
	}
}
