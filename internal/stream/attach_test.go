package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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
		{"missing id", []string{attachCmd, "claude:"}, "missing the session ID"},
		{"subagent ref", []string{attachCmd, "claude:root:agent:sub"}, "is a subagent"},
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

func TestAttachConsoleRejectsDetach(t *testing.T) {
	var out, errout bytes.Buffer
	err := Run(t.Context(), []string{attachCmd, "--console", "--detach", "claude:abc"}, strings.NewReader(""), &out, &errout)
	if err == nil || !strings.Contains(err.Error(), "--console cannot be combined with --detach") {
		t.Fatalf("err = %v, want --console/--detach conflict", err)
	}
}

func TestAttachConsoleStdioEndToEnd(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	const groupULID = "01JTESTGR00000000000000000"
	const repoGroup = "repo_" + groupULID

	transcript := e.transcript(e.repo, id)
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 1))

	writeJSON := func(w http.ResponseWriter, v any) {
		if err := json.NewEncoder(w).Encode(v); err != nil {
			t.Errorf("encode json: %v", err)
		}
	}

	var registered, ended atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/repos/{repo}", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]string{"id": repoGroup, "repo_group_id": groupULID})
	})
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"ackedSeq": 1})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/register", func(w http.ResponseWriter, _ *http.Request) {
		registered.Store(true)
		writeJSON(w, map[string]any{"web": true})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/state/report", func(w http.ResponseWriter, r *http.Request) {
		var st livestream.HostState
		if json.NewDecoder(r.Body).Decode(&st) == nil && st.Phase == "ended" {
			ended.Store(true)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/heartbeat/send", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/commands/claim", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"cursor": 0, "claimed": []any{}, "commands": []any{}})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	streamtest.LiveEnv(t, e.repo, t.TempDir(), srv.URL, e.home)

	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{attachCmd, "--console", "--agent-version", "2.1.345", "claude:" + id}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("attach --console: %v (stderr=%q)", err, errout.String())
	}
	if !registered.Load() {
		t.Fatal("console host never registered")
	}
	if !ended.Load() {
		t.Fatal("console host never reported ended on stdin EOF")
	}
	if strings.Contains(out.String(), "entire stream:") {
		t.Fatalf("stdout must contain only NDJSON in --console mode, got %q", out.String())
	}
	if !strings.Contains(out.String(), `"kind":"ready"`) {
		t.Fatalf("expected ready NDJSON on stdout, got %q", out.String())
	}
}
