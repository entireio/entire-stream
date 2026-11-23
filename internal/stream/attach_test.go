package stream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const attachedID = "44444444-4444-4444-8444-444444444444"

// attachEnv is a checkout with a Claude home, a Pi home and a fake ingest;
// the environment is streamtest.LiveEnv's, in the checkout.
type attachEnv struct {
	repo, home, piHome, api string
	in                      *streamtest.Ingest
}

func newAttachEnv(t *testing.T) *attachEnv {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	e := &attachEnv{repo: repo, home: filepath.Join(t.TempDir(), "claude-home"), piHome: filepath.Join(t.TempDir(), "pi-home"), api: api, in: in}
	streamtest.LiveEnv(t, repo, "", api, e.home)
	t.Setenv(streamtest.PiHomeEnv, e.piHome)
	return e
}

// waitAcked waits until the ingest stored session id's nth event, then for
// the attach to read the ack: stopped before that (Ctrl-C does not wait for
// a POST in flight), the attach counts one event fewer, list shows the
// transcript out of date, and the next one sends it again (the server keeps
// it once).
// The state file can't say when: it records an ack alone only every 15 s.
func (e *attachEnv) waitAcked(t *testing.T, id string, n int) {
	t.Helper()
	streamtest.WaitFor(t, fmt.Sprintf("%d events stored", n), func() bool { return len(e.in.Stored(id)) == n })
	time.Sleep(300 * time.Millisecond)
}

// transcript is session id's transcript, launched in dir.
func (e *attachEnv) transcript(dir, id string) string {
	return filepath.Join(e.home, "projects", streamtest.ClaudeProjectDir(dir), id+".jsonl")
}

// attach runs `entire stream attach ref` until stop is called (Ctrl-C), and
// returns its result and stderr.
func (e *attachEnv) attach(t *testing.T, ref string) (stop func() (string, error)) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var stderr streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() { done <- Run(ctx, []string{attachCmd, ref}, strings.NewReader(""), &stderr, &stderr) }()
	return func() (string, error) {
		cancel()
		select {
		case err := <-done:
			return stderr.String(), err
		case <-time.After(10 * time.Second):
			t.Fatalf("attach did not stop\n%s", stderr.String())
			return "", nil
		}
	}
}

// attach streams a session's history, then its new lines, until Ctrl-C,
// which leaves the stream open; a second attach resumes the same stream,
// and the server has every event once. Nothing is written to .claude.
func TestAttachStreamsHistoryThenLiveAndResumes(t *testing.T) {
	e := newAttachEnv(t)
	sub := filepath.Join(e.repo, "sub")
	path := e.transcript(sub, attachedID)
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(sub, attachedID, 1), streamtest.ClaudeLine(sub, attachedID, 2))

	stop := e.attach(t, "claude:"+attachedID)
	streamtest.WaitFor(t, "the history", func() bool { return len(e.in.Stored(attachedID)) == 3 })
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(sub, attachedID, 3))
	streamtest.WaitFor(t, "the live line", func() bool { return len(e.in.Stored(attachedID)) == 4 })
	e.waitAcked(t, attachedID, 4)
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.Stored(attachedID); !slices.Equal(got, streamtest.Records(3)) {
		t.Fatalf("stored %v, want %v (no session.close)\n%s", got, streamtest.Records(3), stderr)
	}
	// Only the closing line, with what this attach delivered (the open and
	// three records).
	if !regexp.MustCompile(`^stopped streaming claude:` + attachedID + `: 4 events delivered in [0-9]+s\n$`).MatchString(stderr) {
		t.Errorf("attach printed %q, want its closing line only", stderr)
	}
	if !strings.Contains(streamtest.StatusLogs(t, e.repo), "session "+attachedID+": open") {
		t.Errorf("the summary does not say the stream is open:\n%s", streamtest.StatusLogs(t, e.repo))
	}

	streamtest.AppendTo(t, path, streamtest.ClaudeLine(sub, attachedID, 4)) // written while nobody attached
	stop = e.attach(t, "claude:"+attachedID)
	streamtest.WaitFor(t, "the line written meanwhile", func() bool { return len(e.in.Stored(attachedID)) == 5 })
	streamtest.AppendTo(t, path, streamtest.ClaudeLine(sub, attachedID, 5))
	streamtest.WaitFor(t, "the next live line", func() bool { return len(e.in.Stored(attachedID)) == 6 })
	e.waitAcked(t, attachedID, 6) // a duplicate or a close would arrive by now too
	stderr, err = stop()
	if err != nil {
		t.Fatalf("second attach: %v\n%s", err, stderr)
	}
	if want := ": 2 events delivered in "; !strings.Contains(stderr, want) { // this attach's, not the stream's 6
		t.Errorf("second attach printed %q, want %q", stderr, want)
	}
	if got := e.in.Stored(attachedID); !slices.Equal(got, streamtest.Records(5)) {
		t.Fatalf("stored %v, want %v", got, streamtest.Records(5))
	}
	if streams := e.in.StreamIDs(attachedID); len(streams) != 1 {
		t.Fatalf("streams %v, want the second attach to resume the first", streams)
	}
	streamtest.NoClaudeWrites(t, e.repo, e.home, path)
}

// attach refuses a bare ID, a subagent, another agent, an invalid or
// unknown session and another checkout's session, before it touches
// anything.
func TestAttachRefuses(t *testing.T) {
	e := newAttachEnv(t)
	const elsewhereID = "55555555-5555-4555-8555-555555555555"
	other := filepath.Join(t.TempDir(), "other-checkout")
	streamtest.AppendTo(t, e.transcript(other, elsewhereID), streamtest.ClaudeLine(other, elsewhereID, 1))
	streamtest.AppendTo(t, e.transcript(e.repo, attachedID), streamtest.ClaudeLine(e.repo, attachedID, 1))
	for _, tt := range []struct{ ref, want string }{
		{attachedID, "use claude:" + attachedID},
		{"claude:" + attachedID + ":agent:a1", "attach claude:" + attachedID},
		{attachedID + ":agent:a1", "attach claude:" + attachedID},
		{"gemini:" + attachedID, `unknown agent "gemini"`},
		{"claude:", "missing the session ID"},
		{"claude:../x", "not a valid Claude session ID"},
		{"claude:66666666-6666-4666-8666-666666666666", "no such Claude session"},
		{"claude:" + elsewhereID, "ran in \"" + other + "\""},
	} {
		var stderr streamtest.SyncBuffer
		err := Run(t.Context(), []string{attachCmd, tt.ref}, strings.NewReader(""), &stderr, &stderr)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("attach %s: err = %v, want %q", tt.ref, err, tt.want)
		}
	}
	if _, err := os.Stat(filepath.Join(e.repo, agentrun.StateDir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refusal created %s: %v", agentrun.StateDir, err)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Errorf("a refused attach streamed %v", ids)
	}
}

// parseRef reads claude:, pi:, droid:, cursor:, codex: and opencode:
// references and refuses the others.
func TestParseRef(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ ref, agent, id, err string }{
		{ref: "claude:x", agent: "claude", id: "x"},
		{ref: "pi:0199ab", agent: "pi", id: "0199ab"},
		{ref: "droid:0d1e", agent: "droid", id: "0d1e"},
		{ref: "droid:x:agent:a1", agent: "droid", id: "x:agent:a1"}, // Locate refuses the ID
		{ref: "cursor:11111111-1111-4111-8111-111111111111", agent: "cursor", id: "11111111-1111-4111-8111-111111111111"},
		{ref: "codex:01a17007-99aa-7952-9f6d-f9d9cd82e9d0", agent: "codex", id: "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"},
		{ref: "codex:x:agent:a1", agent: "codex", id: "x:agent:a1"}, // Locate refuses the ID
		{ref: "opencode:ses_abc", agent: opencode.Name, id: "ses_abc"},
		{ref: "gemini:x", err: "claude:<session-id>, pi:<session-id>, droid:<session-id>, cursor:<session-id>, codex:<session-id> or opencode:<session-id>"},
		{ref: "x", err: "names no agent: use claude:x, pi:x, droid:x, cursor:x, codex:x or opencode:x"},
		{ref: "x:agent:a1", err: "attach claude:x"},
		{ref: "claude:x:agent:a1", err: "attach claude:x"},
		{ref: "pi:", err: "missing the session ID"},
	} {
		agent, id, err := parseRef(tt.ref)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("parseRef(%q) err = %v, want %q", tt.ref, err, tt.err)
			}
			continue
		}
		if err != nil || agent != tt.agent || id != tt.id {
			t.Errorf("parseRef(%q) = %q, %q, %v, want %q, %q", tt.ref, agent, id, err, tt.agent, tt.id)
		}
	}
}

// An attach whose login the server refuses (401, also after a token
// refresh) sends nothing more, so it ends by itself instead of waiting for
// Ctrl-C: with the refusal as its error, said once, and a hint that no
// --context was given.
func TestAttachEndsWhenTheLoginIsRefused(t *testing.T) {
	e := newAttachEnv(t)
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(refusing.Close)
	t.Setenv(agentrun.APIEnv, refusing.URL)
	streamtest.AppendTo(t, e.transcript(e.repo, attachedID), streamtest.ClaudeLine(e.repo, attachedID, 1))

	var stderr streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(t.Context(), []string{attachCmd, "claude:" + attachedID}, strings.NewReader(""), &stderr, &stderr)
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(20 * time.Second):
		t.Fatalf("attach still runs after its login was refused\n%s", streamtest.StatusLogs(t, e.repo))
	}
	if !errors.Is(err, livestream.ErrUnauthorized) || !strings.HasPrefix(err.Error(), "streaming stopped: ") || !strings.Contains(err.Error(), "no --context was given") {
		t.Errorf("err = %v, want the refused login, with the --context hint", err)
	}
	if strings.Contains(stderr.String(), livestream.ErrUnauthorized.Error()) {
		t.Errorf("the refusal is printed besides the error:\n%s", stderr.String())
	}
	if !strings.Contains(streamtest.StatusLogs(t, e.repo), livestream.ErrUnauthorized.Error()) {
		t.Errorf("the session's log lacks the refusal:\n%s", streamtest.StatusLogs(t, e.repo))
	}
}
