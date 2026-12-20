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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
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

func TestConsoleSlashCommands(t *testing.T) {
	cfg, ok := consoleControls(claude.Name)
	if got := cfg.AllowedSlashCommands; !ok || !cfg.RemoteDecisions || cfg.NoCommandArgs || !slices.Equal(got, []string{"/compact", "/cost", "/model", "/usage"}) {
		t.Fatalf("unexpected Claude console commands: %v", got)
	}
	cfg, ok = consoleControls(pi.Name)
	if !ok || cfg.RemoteDecisions || !cfg.NoCommandArgs {
		t.Fatalf("unexpected Pi controls: %+v", cfg)
	}
	cfg, ok = consoleControls(opencode.Name)
	if !ok || !cfg.DisableStop || cfg.RemoteDecisions || len(cfg.AllowedSlashCommands) != 0 {
		t.Fatalf("unexpected OpenCode controls: %+v", cfg)
	}
	other, ok := consoleControls(codex.Name)
	if got := other.AllowedSlashCommands; ok || len(got) != 0 || other.RemoteDecisions {
		t.Fatalf("unexpected commands for another agent: %v", got)
	}
}

func TestAttachConsoleRejectsDetach(t *testing.T) {
	var out, errout bytes.Buffer
	err := Run(t.Context(), []string{attachCmd, consoleFlagTest, "--detach", "claude:abc"}, strings.NewReader(""), &out, &errout)
	if err == nil || !strings.Contains(err.Error(), "--console cannot be combined with --detach") {
		t.Fatalf("err = %v, want --console/--detach conflict", err)
	}
}

const (
	consoleFlagTest     = "--console"
	shutdownEOF         = "EOF"
	shutdownCancel      = "cancel"
	shutdownSession     = "session.end"
	shutdownPage        = "page End"
	shutdownWatch       = "registration timeout"
	shutdownUnsupported = "server without console routes"
)

func TestAttachConsoleStdioEndToEnd(t *testing.T) {
	for _, shutdown := range []string{shutdownEOF, shutdownPage} {
		t.Run("OpenCode/"+shutdown, func(t *testing.T) { runConsoleAttach(t, shutdown, opencode.Name) })
	}
	for _, shutdown := range []string{shutdownEOF, shutdownCancel, shutdownSession, shutdownPage, shutdownWatch, shutdownUnsupported} {
		t.Run("Claude/"+shutdown, func(t *testing.T) { runConsoleAttach(t, shutdown, claude.Name) })
		t.Run("Pi/"+shutdown, func(t *testing.T) { runConsoleAttach(t, shutdown, pi.Name) })
	}
}

func consoleIngest(t *testing.T, mu *sync.Mutex, delivered *[]string) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		var batch struct {
			Events []struct {
				Seq  int             `json:"seq"`
				Kind string          `json:"kind"`
				Body json.RawMessage `json:"body"`
			} `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil || len(batch.Events) == 0 {
			t.Errorf("invalid batch: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, ev := range batch.Events {
			if ev.Seq != len(*delivered)+1 {
				t.Errorf("non-contiguous event %d after %d", ev.Seq, len(*delivered))
			}
			*delivered = append(*delivered, ev.Kind+" "+string(ev.Body))
		}
		if err := json.NewEncoder(w).Encode(map[string]int{"ack": len(*delivered)}); err != nil {
			t.Error(err)
		}
	}
}

func checkLocalDecisionsHost(t *testing.T, body io.Reader, agent string) {
	t.Helper()
	var reg livestream.HostRegister
	if err := json.NewDecoder(body).Decode(&reg); err != nil || reg.Agent == nil || reg.Agent.Capabilities == nil {
		t.Errorf("missing %s registration", agent)
		return
	}
	name, stop, commands := "OpenCode", false, []string(nil)
	if agent == pi.Name {
		name, stop, commands = "Pi", true, []string{"/model"}
	}
	caps := reg.Agent.Capabilities
	if reg.Agent.Name != name || !caps.Prompt || caps.Stop != stop || !caps.End || caps.Decision || !slices.Equal(caps.Commands, commands) {
		t.Errorf("expected %s, got %s with capabilities %+v", name, reg.Agent.Name, caps)
	}
}

// An older page may send Stop even when the host advertises only prompt
// and End. Require an explicit expiry and let driveConsoleShutdown verify
// that the first frame sent to the plugin is still cmd.finish.
func serveConsoleCommands(t *testing.T, mux *http.ServeMux, pageEnd *atomic.Bool, staleStop bool) {
	t.Helper()
	commands := []livestream.HostCommand{{Seq: 1, Kind: livestream.CommandEnd}}
	if staleStop {
		commands = []livestream.HostCommand{
			{Seq: 1, Kind: livestream.CommandStop, Body: json.RawMessage(`{"prompt_seq":7}`)},
			{Seq: 2, Kind: livestream.CommandEnd},
		}
		var expired atomic.Bool
		t.Cleanup(func() {
			if !expired.Load() {
				t.Error("missing expiry for unsupported Stop")
			}
		})
		mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/events", func(w http.ResponseWriter, r *http.Request) {
			var batch struct {
				Events []struct {
					Kind string `json:"kind"`
					Body struct {
						Seq int64  `json:"seq"`
						Why string `json:"why"`
					} `json:"body"`
				} `json:"events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
				t.Error(err)
			}
			for _, event := range batch.Events {
				if event.Kind == livestream.EventCommandExpired && event.Body.Seq == 1 && event.Body.Why == livestream.CommandLate {
					expired.Store(true)
				}
			}
			if _, err := io.WriteString(w, `{"ids":[1]}`); err != nil {
				t.Error(err)
			}
		})
	}
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/commands/claim", func(w http.ResponseWriter, _ *http.Request) {
		var batch []livestream.HostCommand
		if pageEnd.Swap(false) {
			batch = commands
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"cursor": len(batch), "commands": batch}); err != nil {
			t.Error(err)
		}
	})
}

func runConsoleAttach(t *testing.T, shutdown, agent string) {
	t.Helper()
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	const groupULID = "01JTESTGR00000000000000000"
	const repoGroup = "repo_" + groupULID

	var transcript, finalLine string
	expectedText := "message 2"
	bin := t.TempDir()
	args := []string{attachCmd, consoleFlagTest}
	switch agent {
	case opencode.Name:
		fc := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
		args = append(args, "opencode:"+streamtest.OpenCode1ID)
		expectedText = "Rename the helper."
		bin = fc.Bin
		fc.List(t, streamtest.OpenCode1ID+"@"+e.repo+"@1000")
		fc.ExportAs(t, streamtest.OpenCode1ID, "v1_1.json")
		fc.TouchDB(t)
	case pi.Name:
		args = append(args, "pi:"+streamtest.FakePiID)
		transcript = streamtest.WritePiSession(t, e.piHome, e.repo)
		finalLine = strings.Replace(streamtest.PiAssistantLine, `"hi"`, `"message 2"`, 1) + "\n"
	default:
		args = append(args, "--agent-version", "2.1.345", "claude:"+id)
		transcript = e.transcript(e.repo, id)
		streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 1))
		finalLine = streamtest.ClaudeLine(e.repo, id, 2)
	}

	writeJSON := func(w http.ResponseWriter, v any) {
		if err := json.NewEncoder(w).Encode(v); err != nil {
			t.Errorf("encode json: %v", err)
		}
	}

	var registered, ended atomic.Bool
	if shutdown == shutdownSession {
		t.Setenv("ENTIRE_TEST_REDACTION_CONFIG", `{"scanners":{"betterleaks":true},"inline":{"repo":"PROJECT-[0-9]{6}"},"user_rules":[{"label":"personal","pattern":"PRIVATE-[0-9]{6}"}],"user_rules_checked":true}`)
	}
	var permissionSeen atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/repos/{repo}", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]string{"id": repoGroup, "repo_group_id": groupULID})
	})
	var mu sync.Mutex
	var delivered []string
	var attempts atomic.Int32
	var pageEnd atomic.Bool
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", consoleIngest(t, &mu, &delivered))
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/register", func(w http.ResponseWriter, r *http.Request) {
		if agent != claude.Name {
			checkLocalDecisionsHost(t, r.Body, agent)
		}
		if shutdown == shutdownUnsupported {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if shutdown == shutdownWatch {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if attempts.Add(1) == 1 && shutdown == shutdownEOF {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		registered.Store(true)
		writeJSON(w, map[string]any{"web": true})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/permissions", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Open livestream.PermissionOpen `json:"open"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		summary := request.Open.Summary
		if !strings.Contains(summary, "safe") || strings.Contains(summary, "PROJECT-") || strings.Contains(summary, "PRIVATE-") || !request.Open.SummaryRedacted {
			t.Error("permission summary did not apply both shared rule sets")
		}
		permissionSeen.Store(true)
		writeJSON(w, map[string]string{"state": "pending"})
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
	serveConsoleCommands(t, mux, &pageEnd, agent == opencode.Name && shutdown == shutdownPage)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	streamtest.LiveEnv(t, e.repo, bin, srv.URL, e.home)

	expected := "ready"
	watchOnly := shutdown == shutdownWatch || shutdown == shutdownUnsupported
	if watchOnly {
		expected = "console.unavailable"
	}
	var out, errout bytes.Buffer
	if shutdown != shutdownEOF {
		driveConsoleShutdown(t, shutdown, expected, transcript, finalLine, args, &pageEnd, &out, &errout)
	} else if err := Run(t.Context(), args, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("attach --console: %v (stderr=%q)", err, errout.String())
	}
	if shutdown == shutdownSession && permissionSeen.Load() != (agent == claude.Name) {
		t.Fatalf("unexpected remote permission state for %s: forwarded=%t", agent, permissionSeen.Load())
	}
	if registered.Load() == watchOnly {
		t.Fatal("unexpected console host registration state")
	}
	if ended.Load() == watchOnly {
		t.Fatal("unexpected final console host state")
	}
	if strings.Contains(out.String(), "entire stream:") {
		t.Fatalf("stdout must contain only NDJSON in --console mode, got %q", out.String())
	}
	if !strings.Contains(out.String(), `"kind":"`+expected+`"`) {
		t.Fatalf("expected ready NDJSON on stdout, got %q", out.String())
	}

	mu.Lock()
	defer mu.Unlock()
	events := strings.Join(delivered, "\n")
	if shutdown == shutdownSession || shutdown == shutdownPage || watchOnly {
		if len(delivered) == 0 || !strings.HasPrefix(delivered[len(delivered)-1], streamtest.KindClose+" ") || strings.Count(events, streamtest.KindClose) != 1 || strings.Count(events, expectedText) != 1 {
			t.Fatalf("want final message exactly once before close, got %s", events)
		}
	} else if strings.Contains(events, streamtest.KindClose) {
		t.Fatalf("disconnect closed a resumable session: %s", events)
	}
}

func driveConsoleShutdown(t *testing.T, shutdown, expected, transcript, finalLine string, args []string, pageEnd *atomic.Bool, out, errout *bytes.Buffer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	in, writer := io.Pipe()
	defer writer.Close()
	defer in.Close()
	reader, stdout := io.Pipe()
	defer reader.Close()
	done := make(chan error, 1)
	go func() {
		err := Run(ctx, args, in, io.MultiWriter(out, stdout), errout)
		_ = stdout.Close()
		done <- err
	}()
	var ready struct {
		Kind string `json:"kind"`
	}
	if err := json.NewDecoder(reader).Decode(&ready); err != nil || ready.Kind != expected {
		t.Fatalf("expected ready before cancellation: %v, %v", ready, err)
	}
	if shutdown == shutdownCancel {
		cancel()
	} else {
		if shutdown == shutdownSession {
			if _, err := io.WriteString(writer, `{"kind":"permission.mode","permission_mode":"default"}
{"kind":"permission.ask","request_id":"private","tool":"Read","summary":"safe PROJECT-151525 PRIVATE-785364"}
`); err != nil {
				t.Fatal(err)
			}
		}
		// End immediately after a write, before the normal file debounce.
		if transcript != "" {
			streamtest.AppendTo(t, transcript, finalLine)
		}
		if shutdown == shutdownSession || expected == "console.unavailable" {
			if _, err := io.WriteString(writer, "{\"kind\":\"session.end\"}\n"); err != nil {
				t.Fatal(err)
			}
		} else {
			pageEnd.Store(true)
			var reply struct {
				Kind string `json:"kind"`
			}
			if err := json.NewDecoder(reader).Decode(&reply); err != nil || reply.Kind != "cmd.finish" {
				t.Fatalf("expected cmd.finish, got %v (%v)", reply, err)
			}
		}
	}
	select {
	case err := <-done:
		if err != nil && (shutdown != shutdownCancel || !errors.Is(err, context.Canceled)) {
			t.Fatalf("shutdown: %v (%s)", err, errout.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("attach blocked during shutdown")
	}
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
	// Cancellation can race a reply and cause a legitimate HTTP retry.
	// Count the events the ingest actually stored for this stream.
	stored, err := json.Marshal(e.in.Events(id))
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"message 1", "message 2", "message 3"} {
		if bytes.Count(stored, []byte(text)) != 1 {
			t.Fatalf("wrong number of %s: %s", text, stored)
		}
	}
}

func TestConsoleUnsupportedAgent(t *testing.T) {
	t.Parallel()
	for _, ref := range []string{"codex:abc", "cursor:abc"} {
		err := Run(t.Context(), []string{attachCmd, consoleFlagTest, ref}, strings.NewReader(""), io.Discard, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "--console is not supported") {
			t.Fatalf("%s: %v", ref, err)
		}
	}
}
