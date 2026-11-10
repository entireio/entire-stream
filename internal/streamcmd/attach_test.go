package streamcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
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
)

const attachedID = "44444444-4444-4444-8444-444444444444"

// transcriptLine is user message n of session id, run in cwd.
func transcriptLine(cwd, id string, n int) string {
	line, err := json.Marshal(map[string]any{
		"parentUuid": nil, "isSidechain": false, "type": "user",
		"message":   map[string]string{"role": "user", "content": fmt.Sprintf("message %d", n)},
		"uuid":      fmt.Sprintf("00000000-0000-4000-8000-%012d", n),
		"timestamp": "2026-03-18T00:03:14.992Z", "cwd": cwd, "sessionId": id,
	})
	if err != nil {
		panic(err)
	}
	return string(line) + "\n"
}

// appendTo appends lines to path, creating it and its folder.
func appendTo(t *testing.T, path string, lines ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(strings.Join(lines, "")); err != nil {
		t.Fatal(err)
	}
}

// waitFor waits up to 10 s for ok.
func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// attachEnv is a checkout with a Claude home, a Pi home and a fake ingest;
// the environment is liveEnv's, in the checkout.
type attachEnv struct {
	repo, home, piHome, api string
	in                      *ingest
}

func newAttachEnv(t *testing.T) *attachEnv {
	t.Helper()
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	e := &attachEnv{repo: repo, home: filepath.Join(t.TempDir(), "claude-home"), piHome: filepath.Join(t.TempDir(), "pi-home"), api: api, in: in}
	liveEnv(t, repo, "", api, e.home)
	t.Setenv(piHomeEnv, e.piHome)
	return e
}

// waitAcked waits until session id's saved stream has its ack at n: the
// attach read the server's ack of the events it stored. Stopped before that,
// the attach counts one event fewer and the next one sends it again (the
// server keeps it once).
func (e *attachEnv) waitAcked(t *testing.T, id string, n int64) {
	t.Helper()
	waitFor(t, fmt.Sprintf("the ack of %d events", n), func() bool {
		dir, err := os.OpenRoot(filepath.Join(e.repo, streamsDir))
		if err != nil {
			return false
		}
		defer dir.Close()
		saved, err := livestream.ReadSaved(dir)
		return err == nil && saved[id].LastAck == n
	})
}

// transcript is session id's transcript, launched in dir.
func (e *attachEnv) transcript(dir, id string) string {
	return filepath.Join(e.home, "projects", encode(dir), id+".jsonl")
}

func (e *attachEnv) args(cmd string, more ...string) []string {
	return append([]string{cmd}, more...)
}

// attach runs `entire stream attach ref` until stop is called (Ctrl-C), and
// returns its result and stderr.
func (e *attachEnv) attach(t *testing.T, ref string) (stop func() (string, error)) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var stderr syncBuffer
	done := make(chan error, 1)
	go func() { done <- Run(ctx, e.args("attach", ref), strings.NewReader(""), &stderr, &stderr) }()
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

func records(n int) []string {
	return append([]string{kindOpen}, slices.Repeat([]string{"records"}, n)...)
}

// attach streams a session's history, then its new lines, until Ctrl-C,
// which leaves the stream open; a second attach resumes the same stream,
// and the server has every event once. Nothing is written to .claude.
func TestAttachStreamsHistoryThenLiveAndResumes(t *testing.T) {
	e := newAttachEnv(t)
	sub := filepath.Join(e.repo, "sub")
	path := e.transcript(sub, attachedID)
	appendTo(t, path, transcriptLine(sub, attachedID, 1), transcriptLine(sub, attachedID, 2))

	stop := e.attach(t, "claude:"+attachedID)
	waitFor(t, "the history", func() bool { return len(e.in.stored(attachedID)) == 3 })
	appendTo(t, path, transcriptLine(sub, attachedID, 3))
	waitFor(t, "the live line", func() bool { return len(e.in.stored(attachedID)) == 4 })
	e.waitAcked(t, attachedID, 4)
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.stored(attachedID); !slices.Equal(got, records(3)) {
		t.Fatalf("stored %v, want %v (no session.close)\n%s", got, records(3), stderr)
	}
	// Only the closing line, with what this attach delivered (the open and
	// three records).
	if !regexp.MustCompile(`^stopped streaming claude:` + attachedID + `: 4 events delivered in [0-9]+s\n$`).MatchString(stderr) {
		t.Errorf("attach printed %q, want its closing line only", stderr)
	}
	if !strings.Contains(statusLogs(t, e.repo), "session "+attachedID+": open") {
		t.Errorf("the summary does not say the stream is open:\n%s", statusLogs(t, e.repo))
	}

	appendTo(t, path, transcriptLine(sub, attachedID, 4)) // written while nobody attached
	stop = e.attach(t, "claude:"+attachedID)
	waitFor(t, "the line written meanwhile", func() bool { return len(e.in.stored(attachedID)) == 5 })
	appendTo(t, path, transcriptLine(sub, attachedID, 5))
	waitFor(t, "the next live line", func() bool { return len(e.in.stored(attachedID)) == 6 })
	time.Sleep(300 * time.Millisecond) // a duplicate or a close would arrive by now
	e.waitAcked(t, attachedID, 6)
	stderr, err = stop()
	if err != nil {
		t.Fatalf("second attach: %v\n%s", err, stderr)
	}
	if want := ": 2 events delivered in "; !strings.Contains(stderr, want) { // this attach's, not the stream's 6
		t.Errorf("second attach printed %q, want %q", stderr, want)
	}
	if got := e.in.stored(attachedID); !slices.Equal(got, records(5)) {
		t.Fatalf("stored %v, want %v", got, records(5))
	}
	if streams := e.in.streamIDs(attachedID); len(streams) != 1 {
		t.Fatalf("streams %v, want the second attach to resume the first", streams)
	}
	noClaudeWrites(t, e.repo, e.home, path)
}

// attach refuses a bare ID, a subagent, another agent, an invalid or
// unknown session and another checkout's session, before it touches
// anything.
func TestAttachRefuses(t *testing.T) {
	e := newAttachEnv(t)
	const elsewhereID = "55555555-5555-4555-8555-555555555555"
	other := filepath.Join(t.TempDir(), "other-checkout")
	appendTo(t, e.transcript(other, elsewhereID), transcriptLine(other, elsewhereID, 1))
	appendTo(t, e.transcript(e.repo, attachedID), transcriptLine(e.repo, attachedID, 1))
	for _, tt := range []struct{ ref, want string }{
		{attachedID, "use claude:" + attachedID},
		{"claude:" + attachedID + ":agent:a1", "attach claude:" + attachedID},
		{attachedID + ":agent:a1", "attach claude:" + attachedID},
		{"codex:" + attachedID, `unknown agent "codex"`},
		{"claude:", "missing the session ID"},
		{"claude:../x", "not a valid Claude session ID"},
		{"claude:66666666-6666-4666-8666-666666666666", "no such Claude session"},
		{"claude:" + elsewhereID, "ran in \"" + other + "\""},
	} {
		var stderr syncBuffer
		err := Run(t.Context(), e.args("attach", tt.ref), strings.NewReader(""), &stderr, &stderr)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("attach %s: err = %v, want %q", tt.ref, err, tt.want)
		}
	}
	if _, err := os.Stat(filepath.Join(e.repo, stateDir)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refusal created %s: %v", stateDir, err)
	}
	if ids := e.in.ids(); len(ids) != 0 {
		t.Errorf("a refused attach streamed %v", ids)
	}
}

// noClaudeWrites checks that the checkout has no .claude folder and that
// the Claude home holds only the transcripts.
func noClaudeWrites(t *testing.T, repo, home string, transcripts ...string) {
	t.Helper()
	if _, err := os.Lstat(filepath.Join(repo, ".claude")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s/.claude exists: %v", repo, err)
	}
	err := filepath.WalkDir(home, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !slices.Contains(transcripts, path) {
			t.Errorf("written in the Claude home: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// parseRef reads claude:, pi:, droid: and cursor: references and refuses the
// others.
func TestParseRef(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ ref, agent, id, err string }{
		{ref: "claude:x", agent: "claude", id: "x"},
		{ref: "pi:0199ab", agent: "pi", id: "0199ab"},
		{ref: "droid:0d1e", agent: "droid", id: "0d1e"},
		{ref: "droid:x:agent:a1", agent: "droid", id: "x:agent:a1"}, // Locate refuses the ID
		{ref: "cursor:11111111-1111-4111-8111-111111111111", agent: "cursor", id: "11111111-1111-4111-8111-111111111111"},
		{ref: "codex:x", err: "claude:<session-id>, pi:<session-id>, droid:<session-id> or cursor:<session-id>"},
		{ref: "x", err: "names no agent: use claude:x, pi:x, droid:x or cursor:x"},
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

// attach pi:<id prefix> streams the checkout's Pi session until Ctrl-C, which
// leaves the stream open.
func TestAttachPi(t *testing.T) {
	e := newAttachEnv(t)
	file := writePiSession(t, e.piHome, e.repo)
	appendTo(t, file, piAssistantLine+"\n")

	stop := e.attach(t, "pi:"+fakePiID[:8]) // a prefix: the full ID is reported
	waitFor(t, "the Pi session's records", func() bool { return slices.Contains(e.in.stored(fakePiID), "records") })
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	got := e.in.stored(fakePiID)
	if len(got) == 0 || got[0] != kindOpen || slices.Contains(got, kindClose) {
		t.Fatalf("stored %v, want the session opened with its records and not closed\n%s", got, stderr)
	}
	if log := statusLogs(t, e.repo); !strings.Contains(log, "attached to Pi session "+fakePiID) {
		t.Errorf("attach does not say which Pi session it attached:\n%s", log)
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
	t.Setenv(apiEnv, refusing.URL)
	appendTo(t, e.transcript(e.repo, attachedID), transcriptLine(e.repo, attachedID, 1))

	var stderr syncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(t.Context(), e.args("attach", "claude:"+attachedID), strings.NewReader(""), &stderr, &stderr)
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(20 * time.Second):
		t.Fatalf("attach still runs after its login was refused\n%s", statusLogs(t, e.repo))
	}
	if !errors.Is(err, livestream.ErrUnauthorized) || !strings.HasPrefix(err.Error(), "streaming stopped: ") || !strings.Contains(err.Error(), "no --context was given") {
		t.Errorf("err = %v, want the refused login, with the --context hint", err)
	}
	if strings.Contains(stderr.String(), livestream.ErrUnauthorized.Error()) {
		t.Errorf("the refusal is printed besides the error:\n%s", stderr.String())
	}
	if !strings.Contains(statusLogs(t, e.repo), livestream.ErrUnauthorized.Error()) {
		t.Errorf("the session's log lacks the refusal:\n%s", statusLogs(t, e.repo))
	}
}
