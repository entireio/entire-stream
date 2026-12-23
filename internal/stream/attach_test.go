package stream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func clearCallerSessionEnvs(t *testing.T) {
	t.Helper()
	for _, c := range callerSessionEnvs {
		t.Setenv(c.env, "")
	}
}

func TestAttachFromEnv(t *testing.T) {
	clearCallerSessionEnvs(t)
	if _, _, err := attachFromEnv(); err == nil || !strings.Contains(err.Error(), "entire stream list --unstreamed") {
		t.Fatalf("no env vars: err = %v, want guidance", err)
	}

	t.Setenv(claude.SessionEnv, "11111111-1111-4111-8111-111111111111")
	agent, id, err := attachFromEnv()
	if err != nil || agent != claude.Name || id != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("one env var: (%q, %q, %v)", agent, id, err)
	}

	t.Setenv(codex.SessionEnv, "22222222-2222-4222-8222-222222222222")
	if _, _, err := attachFromEnv(); err == nil || !strings.Contains(err.Error(), "multiple session environment variables") {
		t.Fatalf("two env vars: err = %v, want ambiguity error", err)
	}
}

func TestAttachArgErrors(t *testing.T) {
	clearCallerSessionEnvs(t)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"too many args", []string{attachCmd, "claude:a", "claude:b"}, "at most one"},
		{"bad agent", []string{attachCmd, "bogus:123"}, "unknown agent"},
		{"missing id", []string{attachCmd, "claude:"}, "missing the session ID: use claude:"},
		{"subagent ref", []string{attachCmd, "claude:root:agent:sub"}, "is a subagent, which streams with its root session: entire stream attach claude:root"},
		{"bare UUID subagent ref", []string{attachCmd, "01a275f6-29e0-7ca1-8564-c9c4db0bbaef:agent:sub"}, "entire stream attach claude:01a275f6-29e0-7ca1-8564-c9c4db0bbaef or entire stream attach codex:01a275f6-29e0-7ca1-8564-c9c4db0bbaef"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Run(t.Context(), tc.args, strings.NewReader(""), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Run(%q) = %v, want %q", tc.args, err, tc.want)
			}
		})
	}
}

// Attaching to a Claude session replays its history, follows a live turn
// without claude on PATH, leaves the stream open when stopped, and resumes
// on the same stream (via CLAUDE_CODE_SESSION_ID) with exact event count
// and zero duplicates.
func TestAttachClaudeStreamsHistoryLiveAndResumes(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	transcript := e.transcript(e.repo, id)
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 1))

	ctx1, cancel1 := context.WithCancel(t.Context())
	var out1, err1 streamtest.SyncBuffer
	done1 := make(chan error, 1)
	go func() {
		done1 <- Run(ctx1, []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out1, &err1)
	}()

	streamtest.WaitFor(t, "history delivered", func() bool {
		return len(e.in.Events(id)) >= 1
	})
	if !strings.Contains(out1.String(), "entire stream: live: session "+id) || !strings.Contains(out1.String(), "(Claude)") {
		t.Fatalf("stdout = %q, want live link line", out1.String())
	}
	historyCount := len(e.in.Events(id))

	// Live turn while attached.
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 2))
	streamtest.WaitFor(t, "live turn delivered", func() bool {
		return len(e.in.Events(id)) > historyCount
	})

	// Stop attaching: stream stays open (not closed).
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("first attach: %v (stderr=%q)", err, err1.String())
	}
	stored := e.in.Stored(id)
	if len(stored) == 0 || stored[len(stored)-1] == streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want stream left open", stored)
	}
	beforeCount := len(e.in.Events(id))
	perTurn := beforeCount - historyCount
	if perTurn <= 0 {
		t.Fatalf("perTurn = %d (before=%d, history=%d), want > 0", perTurn, beforeCount, historyCount)
	}
	firstStreamIDs := e.in.StreamIDs(id)

	// A turn written while detached is picked up on re-attach via env var
	// on the same stream ID with exact event count (no duplicates).
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 3))
	t.Setenv(claude.SessionEnv, id)
	ctx2, cancel2 := context.WithCancel(t.Context())
	var out2, err2 streamtest.SyncBuffer
	done2 := make(chan error, 1)
	go func() {
		done2 <- Run(ctx2, []string{attachCmd}, strings.NewReader(""), &out2, &err2)
	}()
	wantTotal := beforeCount + perTurn
	streamtest.WaitFor(t, "resumed turn delivered", func() bool {
		return len(e.in.Events(id)) >= wantTotal
	})
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("second attach: %v (stderr=%q)", err, err2.String())
	}
	if got := e.in.StreamIDs(id); len(got) != len(firstStreamIDs) {
		t.Fatalf("stream IDs = %v, want same single stream %v", got, firstStreamIDs)
	}
	if got := len(e.in.Events(id)); got != wantTotal {
		t.Fatalf("event count = %d, want exact %d (no duplicates)", got, wantTotal)
	}
}

// Foreground attach prints the live link at once but says streaming only
// once the server has acked the session's content: plugins show starting
// until then.
func TestAttachSaysStreamingOnlyOnceTheServerAcks(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	release := e.in.Hold()
	t.Cleanup(release)

	ctx, cancel := context.WithCancel(t.Context())
	var out, errOut streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out, &errOut)
	}()
	streamtest.WaitFor(t, "live link", func() bool {
		return strings.Contains(out.String(), "entire stream: live: session "+id)
	})
	// The marker comes first: a plugin seeing the live line without it is
	// talking to an older build, which never says streaming.
	if !strings.HasPrefix(out.String(), agentrun.StartingLine+"\n") {
		t.Fatalf("stdout = %q, want the starting marker before the live line", out.String())
	}
	streamtest.WaitFor(t, "a request held", func() bool { return e.in.Pending() > 0 })
	if strings.Contains(out.String(), agentrun.StreamingLine) {
		t.Fatalf("stdout = %q: streaming before any ack", out.String())
	}

	release()
	streamtest.WaitFor(t, "streaming line", func() bool {
		return strings.Contains(out.String(), agentrun.StreamingLine+"\n")
	})
	// A later turn, acked too, says nothing more.
	before := len(e.in.Events(id))
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 2))
	streamtest.WaitFor(t, "the next turn delivered", func() bool { return len(e.in.Events(id)) > before })
	if got := strings.Count(out.String(), agentrun.StreamingLine+"\n"); got != 1 {
		t.Fatalf("stdout = %q: streaming said %d times, want once", out.String(), got)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("attach: %v (stderr=%q)", err, errOut.String())
	}
}

// OpenCode's attach says streaming only once the server acked the
// conversation, not session.open alone: its log is filled before its stream
// starts. The fake's export is slow, so a stream started on an empty log
// would have session.open acked long before the conversation is exported.
func TestAttachOpenCodeSaysStreamingOnceTheConversationIsAcked(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake opencode is a shell script")
	}
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	id := streamtest.OpenCode1ID
	fc := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	streamtest.LiveEnv(t, e.repo, fc.Bin, e.api, e.home)
	fc.List(t, id+"@"+e.repo+"@1000")
	fc.ExportAs(t, id, "v1_1.json")
	fc.TouchDB(t)
	fc.SlowExports(t, "0.8")

	ctx, cancel := context.WithCancel(t.Context())
	var out, errOut streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, "opencode:" + id}, strings.NewReader(""), &out, &errOut)
	}()
	streamtest.WaitFor(t, "streaming line", func() bool {
		select {
		case err := <-done:
			t.Fatalf("attach exited early: %v (stdout=%q, stderr=%q)", err, out.String(), errOut.String())
		default:
		}
		return strings.Contains(out.String(), agentrun.StreamingLine+"\n")
	})
	// What the server had acked when attach said streaming: the whole
	// conversation, everything the run delivers (nothing changes after).
	atStreaming := e.in.Stored(id)
	if len(atStreaming) < 2 {
		t.Fatalf("stored kinds = %v when attach said streaming, want the conversation too", atStreaming)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("attach: %v (stderr=%q)", err, errOut.String())
	}
	if final := e.in.Stored(id); len(final) != len(atStreaming) {
		t.Fatalf("stored kinds = %v when attach said streaming, %v in the end: want all of it at streaming", atStreaming, final)
	}
}

// A server failing the first sends: attach keeps retrying and says
// streaming only once a send is acked.
func TestAttachSaysStreamingOnlyAfterARetrySucceeds(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	e.in.FailNext(2, http.StatusServiceUnavailable)

	ctx, cancel := context.WithCancel(t.Context())
	var out, errOut streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out, &errOut)
	}()
	streamtest.WaitFor(t, "a failed send", func() bool { return e.in.Failed() >= 1 })
	if e.in.Failed() < 2 && strings.Contains(out.String(), agentrun.StreamingLine) {
		t.Fatalf("stdout = %q: streaming while sends fail", out.String())
	}
	streamtest.WaitFor(t, "streaming after the retry", func() bool {
		return strings.Contains(out.String(), agentrun.StreamingLine+"\n")
	})
	if e.in.Failed() != 2 || len(e.in.Events(id)) == 0 {
		t.Fatalf("failed %d, events %d: want streaming only after the 2 failures and an ack", e.in.Failed(), len(e.in.Events(id)))
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("attach: %v (stderr=%q)", err, errOut.String())
	}
}

func TestAttachRefusesLockedSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	transcript := e.transcript(e.repo, id)
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 1))

	client := livestream.NewClient(livestream.Config{
		StateDir: e.repo + "/" + agentrun.StreamsDir,
		Holder:   "entire stream claude",
	})
	defer client.Close()
	if err := client.Claim(id); err != nil {
		t.Fatal(err)
	}

	var out, errout bytes.Buffer
	err := Run(t.Context(), []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out, &errout)
	var locked *agentrun.SessionStreamedError
	if !errors.As(err, &locked) {
		t.Fatalf("err = %v, want *agentrun.SessionStreamedError", err)
	}
	if len(e.in.Events(id)) != 0 {
		t.Fatalf("events sent despite lock: %d", len(e.in.Events(id)))
	}
}

func TestAttachRefusesMissingSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	_ = newListEnv(t)
	err := Run(t.Context(), []string{attachCmd, "claude:cccccccc-cccc-4ccc-8ccc-cccccccccccc"}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "the Claude session to attach") {
		t.Fatalf("err = %v, want missing Claude session error", err)
	}
}

func TestAttachSubagentHintSuggestsAttach(t *testing.T) {
	clearCallerSessionEnvs(t)
	err := Run(t.Context(), []string{attachCmd, "claude:11111111-1111-4111-8111-111111111111:agent:a1"}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "entire stream attach claude:11111111-1111-4111-8111-111111111111") {
		t.Fatalf("err = %v, want attach subagent hint", err)
	}
}

// verifyAttach runs `entire stream attach <ref>`, waits for at least one
// event on id, checks the live link output names wantAgent, cancels, and
// asserts clean exit with the stream left open.
func verifyAttach(t *testing.T, in *streamtest.Ingest, ref, id, wantAgent string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var out, errout streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, ref}, strings.NewReader(""), &out, &errout)
	}()
	streamtest.WaitFor(t, wantAgent+" history delivered", func() bool {
		select {
		case err := <-done:
			t.Fatalf("attach %s exited early: %v (stdout=%q, stderr=%q)", ref, err, out.String(), errout.String())
		default:
		}
		return len(in.Events(id)) >= 1
	})
	if !strings.Contains(out.String(), "entire stream: live: session "+id) || !strings.Contains(out.String(), "("+wantAgent+")") {
		t.Fatalf("stdout = %q, want live link for %s (%s)", out.String(), id, wantAgent)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("attach %s: %v (stderr=%q)", ref, err, errout.String())
	}
	if stored := in.Stored(id); len(stored) == 0 || stored[len(stored)-1] == streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want stream left open", stored)
	}
}

func TestAttachAllOtherAgents(t *testing.T) {
	t.Run("pi", func(t *testing.T) {
		clearCallerSessionEnvs(t)
		e := newListEnv(t)
		_ = streamtest.WritePiSession(t, e.piHome, e.repo)
		verifyAttach(t, e.in, "pi:"+streamtest.FakePiID, streamtest.FakePiID, "Pi")
	})

	t.Run("codex", func(t *testing.T) {
		clearCallerSessionEnvs(t)
		e := newListEnv(t)
		const id = "019d0000-0000-7000-8000-000000000001"
		codexHome := filepath.Join(t.TempDir(), "codex-home")
		t.Setenv("CODEX_HOME", codexHome)
		rollout := streamtest.WriteCodexRollout(t, codexHome, id, e.repo)
		meta := `{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":"` + id + `","cwd":"` + strings.ReplaceAll(e.repo, `\`, `\\`) + `","source":"cli"}}`
		turn := strings.Join([]string{
			meta,
			`{"timestamp":"2030-01-02T03:04:06.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}`,
			`{"timestamp":"2030-01-02T03:04:06.000Z","type":"turn_context","payload":{"turn_id":"t1","model":"model-1"}}`,
			`{"timestamp":"2030-01-02T03:04:07.000Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello from codex"}]}}`,
			`{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"hello from codex"}]}}}`,
			`{"timestamp":"2030-01-02T03:04:08.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"AgentMessage","id":"m1","content":[{"type":"Text","text":"Hi."}]}}}`,
			`{"timestamp":"2030-01-02T03:04:09.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}`,
		}, "\n") + "\n"
		if err := os.WriteFile(rollout, []byte(turn), 0o600); err != nil {
			t.Fatal(err)
		}
		verifyAttach(t, e.in, "codex:"+id, id, "Codex")
	})

	t.Run("droid", func(t *testing.T) {
		clearCallerSessionEnvs(t)
		e := newListEnv(t)
		const id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
		droidHome := filepath.Join(t.TempDir(), "droid-home")
		t.Setenv(streamtest.DroidHomeEnv, droidHome)
		_ = streamtest.WriteDroidSession(t, droidHome, e.repo, id, time.Now())
		verifyAttach(t, e.in, "droid:"+id, id, "Droid")
	})

	t.Run("cursor", func(t *testing.T) {
		clearCallerSessionEnvs(t)
		e := newListEnv(t)
		streamtest.CursorEnv(t)
		const id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
		cursorHome := filepath.Join(os.Getenv("HOME"), ".cursor")
		_ = streamtest.CursorChat(t, cursorHome, e.repo, id, 1000, streamtest.CursorU1, streamtest.CursorA1)
		verifyAttach(t, e.in, "cursor:"+id, id, "Cursor")
	})

	t.Run("cursor ide", func(t *testing.T) {
		clearCallerSessionEnvs(t)
		e := newListEnv(t)
		streamtest.CursorEnv(t)
		const id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
		cursorHome := filepath.Join(os.Getenv("HOME"), ".cursor")
		_ = streamtest.CursorTranscript(t, cursorHome, e.repo, id, streamtest.CursorU1, streamtest.CursorA1)
		verifyAttach(t, e.in, "cursor:"+id, id, "Cursor")
	})

	t.Run("opencode", func(t *testing.T) {
		clearCallerSessionEnvs(t)
		e := newListEnv(t)
		id := streamtest.OpenCode1ID
		fc := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
		streamtest.LiveEnv(t, e.repo, fc.Bin, e.api, e.home)
		fc.List(t, id+"@"+e.repo+"@1000")
		fc.ExportAs(t, id, "v1_1.json")
		fc.TouchDB(t)
		verifyAttach(t, e.in, "opencode:"+id, id, "OpenCode")
	})
}

func TestLegacyResumeFromClaudeJSONL(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	path := e.transcript(e.repo, id)
	run := func(want string) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var out, errout streamtest.SyncBuffer
		done := make(chan error, 1)
		go func() { done <- Run(ctx, []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out, &errout) }()
		streamtest.WaitFor(t, want, func() bool {
			for _, body := range e.in.Events(id) {
				if bytes.Contains(body, []byte(want)) {
					return true
				}
			}
			return false
		})
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("%v %s", err, errout.String())
		}
	}
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(e.repo, id, 1))
	run("message 1")
	state := filepath.Join(e.repo, agentrun.StreamsDir, id+".json")
	data, err := os.ReadFile(state)
	if err != nil || !bytes.Contains(data, []byte("claude/3")) {
		t.Fatalf("missing saved format: %v", err)
	}
	// The initial user-only transcript is identical under either parser.
	if err := os.WriteFile(state, bytes.ReplaceAll(data, []byte("claude/3"), []byte("claude/2")), 0600); err != nil {
		t.Fatal(err)
	}
	first := e.in.StreamIDs(id)[0]
	// On a resumed legacy stream the original text must still be emitted,
	// not the plugin text which a fresh claude/3 parser would substitute.
	row := strings.Replace(streamtest.ClaudeLine(e.repo, id, 2), `"message":`,
		`"origin":{"kind":"plugin","name":"entire-stream"},"pluginPrompt":{"name":"entire-stream","text":"unwrapped"},"message":`, 1)
	streamtest.AppendTo(t, path, row)
	run("message 2")
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(e.repo, id, 3))
	run("message 3")
	if ids := e.in.StreamIDs(id); len(ids) != 1 || ids[0] != first {
		t.Fatalf("restarted %v", ids)
	}
	wire := bytes.Join(e.in.Received(), nil)
	for _, text := range []string{"message 1", "message 2", "message 3"} {
		if bytes.Count(wire, []byte(text)) != 1 {
			t.Fatalf("wrong number of %s: %s", text, wire)
		}
	}
}
