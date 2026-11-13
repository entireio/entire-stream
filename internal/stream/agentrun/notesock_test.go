//go:build unix

package agentrun

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const (
	socketFlag = "--socket"
	eventFlag  = "--event"
)

// servedHeadsUp is a heads-up with answer polled, served on a socket in a
// new socket folder.
func servedHeadsUp(t *testing.T, answer ...livestream.Overlap) (*NoteSocket, *HeadsUp) {
	t.Helper()
	src := &fakeOverlaps{answer: answer}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	h.poll(t.Context())
	sock, err := listenHook(filepath.Join(streamtest.ShortTempDir(t), "entire-stream"), "/repo", "s1")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); sock.serve(h) }()
	t.Cleanup(func() { sock.close(); <-done })
	return sock, h
}

// testSession is the session servedHeadsUp's socket serves.
const testSession = "s1"

// hookInput is a hook's input in the main agent of session.
func hookInput(session string) string {
	return `{"session_id":"` + session + `","hook_event_name":"PostToolUse","tool_name":"Write","tool_input":{"file_path":"a.go"}}`
}

// subagentInput is a hook's input in a subagent of testSession (which
// carries its parent's session_id).
const subagentInput = `{"session_id":"s1","hook_event_name":"PostToolUse","tool_name":"Write","agent_id":"a1b2","agent_type":"Explore"}`

// hookOutput runs the subcommand as a hook in the main agent of its
// --session (testSession when args name none) would, and returns what it
// printed.
func hookOutput(t *testing.T, args ...string) string {
	t.Helper()
	session := testSession
	if i := slices.Index(args, sessionFlag); i >= 0 && i+1 < len(args) {
		session = args[i+1]
	}
	return hookOutputWith(t, strings.NewReader(hookInput(session)), args...)
}

// hookOutputWith is hookOutput with in as the hook's input.
func hookOutputWith(t *testing.T, in io.Reader, args ...string) string {
	t.Helper()
	if !slices.Contains(args, sessionFlag) {
		args = append(args, sessionFlag, testSession)
	}
	var out bytes.Buffer
	if err := claudeNoteHook.Run(args, in, &out); err != nil {
		t.Fatalf("heads-up failed: %v", err)
	}
	return out.String()
}

// A hook in a subagent, in another conversation (after /clear or /resume
// inside claude), or whose input can't be read in time or isn't Claude's,
// prints nothing and takes nothing, for either event: the note stays
// queued for the streamed session's main agent, whose next hook gives it.
// The main agent of claude --agent (an agent_type, no agent_id) gets it.
func TestHookOnlyInTheSessionsMainAgent(t *testing.T) {
	t.Parallel()
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	for _, event := range []string{claude.UserPromptSubmit, claude.PostToolUse} {
		hook := []string{socketFlag, sock.path, eventFlag, event}
		stalled, w := io.Pipe() // a stdin that never ends
		t.Cleanup(func() { _ = w.Close() })
		start := time.Now()
		if out := hookOutputWith(t, stalled, hook...); out != "" {
			t.Fatalf("%s: a stalled input printed %q", event, out)
		}
		if took := time.Since(start); took > 2*time.Second {
			t.Fatalf("%s: a stalled input held the hook %v", event, took)
		}
		for name, input := range map[string]string{
			"subagent":           subagentInput,
			"other conversation": hookInput("s2"),
			"no session":         `{"hook_event_name":"UserPromptSubmit"}`,
			"empty":              "",
			"not json":           "{",
			"not object":         `["agent_id"]`,
			"bad agent_id":       `{"session_id":"s1","agent_id":1}`,
			"too long":           `{"session_id":"s1","x":"` + strings.Repeat("x", claude.MaxHookInput) + `"}`,
		} {
			if out := hookOutputWith(t, strings.NewReader(input), hook...); out != "" {
				t.Errorf("%s, %s: printed %q", event, name, out)
			}
		}
	}
	if text, _ := h.pending(); !strings.Contains(text, `"a.go"`) {
		t.Fatalf("the note is no longer queued: %q", text)
	}
	named := `{"session_id":"s1","agent_type":"reviewer","hook_event_name":"PostToolUse"}`
	if out := hookOutputWith(t, strings.NewReader(named), socketFlag, sock.path, eventFlag, claude.PostToolUse); !strings.Contains(out, `\"a.go\"`) {
		t.Fatalf("the --agent main agent's hook printed %q", out)
	}
	// Marked given once the socket has read the acknowledgement.
	streamtest.WaitFor(t, "the note given", func() bool { text, _ := h.pending(); return text == "" })
}

// A hook without --session (an older command line) prints nothing.
func TestHookNeedsTheSession(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	var out bytes.Buffer
	if err := claudeNoteHook.Run([]string{socketFlag, sock.path, eventFlag, claude.UserPromptSubmit}, strings.NewReader(hookInput(testSession)), &out); err != nil || out.Len() != 0 {
		t.Fatalf("printed %q, %v", out.String(), err)
	}
}

// A session ID is a UUID: the hook's session_id matches --session in any
// case (claude may be given it in capitals).
func TestHookMatchesTheSessionInAnyCase(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	in := strings.NewReader(hookInput(strings.ToUpper(testSession)))
	if out := hookOutputWith(t, in, socketFlag, sock.path, eventFlag, claude.PostToolUse); !strings.Contains(out, `\"a.go\"`) {
		t.Fatalf("printed %q", out)
	}
}

// An input over the bound is refused, and read to its end within the
// hook's time, so the agent's write of it doesn't fail on a closed pipe.
func TestHookReadsAnInputOverTheBoundToItsEnd(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	r, w := io.Pipe()
	wrote := make(chan error, 1)
	go func() {
		_, err := w.Write([]byte(`{"session_id":"s1","x":"` + strings.Repeat("x", 2*claude.MaxHookInput) + `"}`))
		_ = w.Close()
		wrote <- err
	}()
	if out := hookOutputWith(t, r, socketFlag, sock.path, eventFlag, claude.PostToolUse); out != "" {
		t.Fatalf("printed %q", out)
	}
	select {
	case err := <-wrote:
		if err != nil {
			t.Fatalf("the agent's write: %v", err)
		}
	case <-time.After(time.Second):
		_ = r.Close()
		t.Fatal("the rest of the input was left unread")
	}
}

func TestHookPrintsTheNoteOnce(t *testing.T) {
	t.Parallel()
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.PostToolUse)
	var got struct {
		Output struct {
			Event   string `json:"hookEventName"`
			Context string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("output %q: %v", out, err)
	}
	if got.Output.Event != claude.PostToolUse || got.Output.Context != notePrefix+`"bob"'s live session also edited "a.go" 1 min ago and is still running.` {
		t.Fatalf("output %+v", got)
	}
	// Given: the next hook prints nothing.
	if out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("second hook printed %q", out)
	}
	if text, _ := h.pending(); text != "" {
		t.Fatalf("still pending: %s", text)
	}
}

func TestHookPrintsNothingWithoutANote(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t)
	missing := filepath.Join(filepath.Dir(sock.path), "missing.sock")
	for _, args := range [][]string{
		{socketFlag, sock.path, eventFlag, claude.UserPromptSubmit}, // no overlaps
		{socketFlag, missing, eventFlag, claude.UserPromptSubmit},   // entire stream isn't running
		{socketFlag, sock.path, eventFlag, "Stop"},                  // not an event it answers
		{socketFlag, sock.path, "--unknown"},
		{socketFlag, sock.path},
		{},
	} {
		if out := hookOutput(t, args...); out != "" {
			t.Errorf("%q printed %q", args, out)
		}
	}
}

func TestHookGivesUpAfter200ms(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(streamtest.ShortTempDir(t), "entire-stream")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "slow.sock")
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() }) // accepted, never answered
		}
	}()
	start := time.Now()
	if out := hookOutput(t, socketFlag, path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("printed %q", out)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("took %v, want about %v", took, hookWait)
	}
}

func TestHookRefusesAnOpenSocketFolder(t *testing.T) {
	t.Parallel()
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	dir := filepath.Dir(sock.path)
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("read a socket in a folder others can open: %q", out)
	}
	if text, _ := h.pending(); text == "" {
		t.Fatal("the note was given")
	}
	// This user's folder is made private again when a socket is opened in
	// it.
	again, err := listenHook(dir, "/other", "s2")
	if err != nil {
		t.Fatalf("listening in this user's open folder: %v", err)
	}
	again.close()
	if info, err := os.Lstat(dir); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("the folder: %v, %v", info, err)
	}
	// Never through a link to a private folder.
	link := filepath.Join(filepath.Dir(dir), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if out := hookOutput(t, socketFlag, filepath.Join(link, filepath.Base(sock.path)), eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("read a socket through a link: %q", out)
	}
	if _, err := listenHook(link, "/other", "s2"); err == nil {
		t.Fatal("listened in a link")
	}
}

func TestHookRefusesWhatIsNotASocket(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(streamtest.ShortTempDir(t), "entire-stream")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A file where the socket would be is neither read nor replaced.
	path := socketPath(dir, "/repo", "s1", "00000000")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out := hookOutput(t, socketFlag, path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("printed %q", out)
	}
	sock, err := listenHook(dir, "/repo", "s1") // its own name: the file stays
	if err != nil {
		t.Fatal(err)
	}
	sock.close()
	if data, err := os.ReadFile(path); err != nil || string(data) != "x" {
		t.Fatalf("the file: %q, %v", data, err)
	}
}

func TestSocketPathIsBounded(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(streamtest.ShortTempDir(t), strings.Repeat("d", 100))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := listenHook(filepath.Join(dir, "entire-stream"), "/repo", "s1"); err == nil || !strings.Contains(err.Error(), "103") {
		t.Fatalf("a socket path over %d bytes: %v", maxSocketPath, err)
	}
}

func TestSocketIsPrivateAndRemoved(t *testing.T) {
	t.Parallel()
	const id = "8f2d0c4e-3b1a-4c55-9d7e-1a2b3c4d5e6f:agent:a1"
	dir := filepath.Join(streamtest.ShortTempDir(t), "entire-stream")
	sock, err := listenHook(dir, "/repo", id)
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]os.FileMode{dir: 0o700, sock.path: 0o600} {
		info, err := os.Lstat(path)
		if err != nil || info.Mode().Perm() != want {
			t.Fatalf("%s: %v, %v; want mode %o", path, info.Mode(), err, want)
		}
	}
	// Another session of the checkout, and the same session in another
	// checkout, get sockets of their own.
	second, err := listenHook(dir, "/repo", "9a8b7c6d-0000-4000-8000-000000000000")
	if err != nil || second.path == sock.path {
		t.Fatalf("a second session's socket: %v, %v", second, err)
	}
	second.close()
	if other := socketPath(dir, "/other", id, nonceOf(sock.path)); other == sock.path {
		t.Fatal("two checkouts share a socket")
	}
	// Each run's socket has a name of its own (a nonce): hooks left
	// naming a crashed run's socket never reach a later run's.
	ul, ok := sock.ln.(*net.UnixListener)
	if !ok {
		t.Fatalf("listener %T", sock.ln)
	}
	ul.SetUnlinkOnClose(false)
	_ = ul.Close()
	again, err := listenHook(dir, "/repo", id)
	if err != nil || again.path == sock.path || len(filepath.Base(again.path)) != len(filepath.Base(sock.path)) {
		t.Fatalf("a later run's socket: %v, %v (the first: %s)", again, err, sock.path)
	}
	again.close()
	if _, err := os.Lstat(again.path); !os.IsNotExist(err) {
		t.Fatalf("the socket is still there: %v", err)
	}
}

// nonceOf is the run's nonce in socket path's name.
func nonceOf(path string) string {
	name := strings.TrimSuffix(filepath.Base(path), ".sock")
	return name[strings.LastIndexByte(name, '-')+1:]
}

// A hook that reads the note but doesn't acknowledge it (it was killed, or
// ran out of time) leaves it queued for the next one.
func TestNoteStaysQueuedUntilAcknowledged(t *testing.T) {
	t.Parallel()
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "unix", sock.path)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil || !strings.Contains(string(data), `"a.go"`) {
		t.Fatalf("read %q, %v", data, err)
	}
	// The server gives up on the acknowledgement after hookWait.
	time.Sleep(2 * hookWait)
	if text, _ := h.pending(); text == "" {
		t.Fatal("an unacknowledged note was marked given")
	}
	if out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); !strings.Contains(out, `a.go`) {
		t.Fatalf("the next hook printed %q", out)
	}
}

// The socket folder is the user's runtime folder on Linux when there is
// one, else a folder of the user's in the temporary folder.
func TestSocketDir(t *testing.T) {
	runtimeDir := t.TempDir()
	t.Setenv("TMPDIR", "/tmp/es-tmp") // never created
	fallback := "/tmp/es-tmp/entire-stream-" + strconv.Itoa(os.Getuid())
	for xdg, linux := range map[string]string{
		runtimeDir:                           filepath.Join(runtimeDir, "entire-stream"),
		filepath.Join(runtimeDir, "missing"): fallback,
		"relative":                           fallback,
		"":                                   fallback,
	} {
		t.Setenv("XDG_RUNTIME_DIR", xdg)
		want := fallback
		if runtime.GOOS == "linux" {
			want = linux
		}
		if got := SocketDir(); got != want {
			t.Errorf("XDG_RUNTIME_DIR=%q: SocketDir() = %s, want %s", xdg, got, want)
		}
	}
}

// failingWriter is a stdout that can't be written.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

// A note the subcommand couldn't print isn't acknowledged: the next hook
// gives it.
func TestHookAcknowledgesOnlyWhatItPrinted(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	if err := claudeNoteHook.Run([]string{socketFlag, sock.path, sessionFlag, testSession, eventFlag, claude.UserPromptSubmit}, strings.NewReader(hookInput(testSession)), failingWriter{}); err != nil {
		t.Fatal(err)
	}
	if out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); !strings.Contains(out, `a.go`) {
		t.Fatalf("the next hook printed %q", out)
	}
}

// The hook command, run by a shell as Claude runs it, reaches the socket
// from a program whose path has a space and a quote.
func TestHookCommandRunsInAShell(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "my bin", "it's")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "entire-stream")
	if err := os.Symlink(exe, link); err != nil {
		t.Fatal(err)
	}
	var settings struct {
		Hooks map[string][]struct {
			Hooks []struct {
				Command string `json:"command"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	const session = "s'1" // quoted too
	hooks := claude.HeadsUpHooks(func(event string) string { return NoteHookCommand(link, sock.path, session, event) })
	args, _, err := claude.WithHooks(nil, nil, "/", hooks, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(args[1]), &settings); err != nil {
		t.Fatal(err)
	}
	command := settings.Hooks[claude.PostToolUse][0].Hooks[0].Command
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", command)
	cmd.Stdin = strings.NewReader(`{"session_id":"s'1","hook_event_name":"PostToolUse"}`)
	out, err := cmd.Output()
	if err != nil || !strings.Contains(string(out), `\"a.go\"`) || !strings.Contains(string(out), claude.PostToolUse) {
		t.Fatalf("%s printed %q, %v", command, out, err)
	}
}

// A run's leftovers (a socket no one serves, merged settings beside it or
// alone) are removed by the next; a socket a run serves, and its
// settings, are kept, and so is the caller's own.
func TestStaleSocketsArePruned(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(streamtest.ShortTempDir(t), "entire-stream")
	live, err := listenHook(dir, "/repo", "live")
	if err != nil {
		t.Fatal(err)
	}
	defer live.close()
	own := socketPath(dir, "/repo", "own", "00000001")
	// A socket left by a killed run: its file stays, no one listens.
	stale := socketPath(dir, "/repo", "stale", "00000002")
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", stale)
	if err != nil {
		t.Fatal(err)
	}
	ul, ok := ln.(*net.UnixListener)
	if !ok {
		t.Fatalf("listener %T", ln)
	}
	ul.SetUnlinkOnClose(false)
	_ = ul.Close()
	orphan := filepath.Join(dir, "0123456789abcdef"+settingsSuffix)
	other := filepath.Join(dir, "notes.txt")
	for _, f := range []string{settingsPath(live.path), settingsPath(stale), settingsPath(own), orphan, other} {
		if err := os.WriteFile(f, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pruneStale(dir, own)
	for path, kept := range map[string]bool{
		live.path: true, settingsPath(live.path): true, settingsPath(own): true, other: true,
		stale: false, settingsPath(stale): false, orphan: false,
	} {
		if _, err := os.Lstat(path); (err == nil) != kept {
			t.Errorf("%s: kept %v, want %v", filepath.Base(path), err == nil, kept)
		}
	}
}

// setPeerChecked makes the socket's peer checkable or not for the test.
// Tests using it don't run in parallel.
func setPeerChecked(t *testing.T, ok bool) {
	t.Helper()
	before := peerChecked
	peerChecked = ok
	t.Cleanup(func() { peerChecked = before })
}

// Where the socket's caller can't be verified, no socket opens and a
// hook's subcommand connects to nothing.
func TestNoPeerCredentialsFailClosed(t *testing.T) {
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	setPeerChecked(t, false)
	if out := hookOutput(t, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("the hook printed %q", out)
	}
	if text, _ := h.pending(); text == "" {
		t.Fatal("the note was taken")
	}
	if _, err := listenHook(filepath.Join(streamtest.ShortTempDir(t), "entire-stream"), "/repo", "s2"); err == nil {
		t.Fatal("a socket was opened")
	}
}

// Signals held while the heads-up ends don't end the process.
func TestHeldSignalsDontEndTheProcess(t *testing.T) {
	release := HoldSignals()
	defer release()
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // a SIGHUP not held would have ended the test binary by now
}

// The agent's note end to end, from entire-api's overlaps route (an
// httptest model) through the stream client, the poller and the socket to
// the hook subcommand: a session and its subagent editing one file are one
// heads-up, another family's subagent is its own; each is told once, in
// the status log and to the agent; a session that is gone from the answer
// before the agent's next step is not told to it; and a restart tells
// nothing again.
func TestHeadsUpEndToEndToTheAgent(t *testing.T) {
	api := &overlapsAPI{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions/{session}/overlaps", func(w http.ResponseWriter, r *http.Request) {
		api.mu.Lock()
		api.asked = append(api.asked, r.PathValue("session"))
		api.auth = append(api.auth, r.Header.Get("Authorization"))
		answer := api.answer
		api.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, answer) //nolint:errcheck // the client retries
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	at := time.Now().Add(-2 * time.Minute).UTC().Format(time.RFC3339)
	item := func(session, root, path string) string {
		b, err := json.Marshal(map[string]any{"path": path, "sessionId": session, "familyRoot": root,
			"owner": map[string]string{"id": "u2", "login": "bob"}, "lastEditAt": at, "own": false})
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	answer := func(items ...string) string { return `{"overlaps":[` + strings.Join(items, ",") + `]}` }
	state := t.TempDir()
	const root = "root-session"

	var mu sync.Mutex
	var lines []string
	report := func(s string) { mu.Lock(); lines = append(lines, s); mu.Unlock() }
	told := func() []string {
		mu.Lock()
		defer mu.Unlock()
		var out []string
		for _, l := range lines {
			if strings.HasPrefix(l, "heads-up: \"bob\"") {
				out = append(out, l)
			}
		}
		return out
	}
	start := func() (string, func()) {
		client := livestream.NewClient(livestream.Config{Credentials: staticCreds{srv.URL}, StateDir: state, Report: report})
		if err := client.Claim(root); err != nil {
			t.Fatal(err)
		}
		h := newHeadsUp(client, root, report, nil)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); h.run(ctx, nil) }()
		sock, err := listenHook(filepath.Join(streamtest.ShortTempDir(t), "entire-stream"), "/repo", root)
		if err != nil {
			t.Fatal(err)
		}
		served := make(chan struct{})
		go func() { defer close(served); sock.serve(h) }()
		return sock.path, func() { sock.close(); <-served; cancel(); <-done; client.Close() }
	}
	hook := func(socket string) string {
		return hookOutput(t, socketFlag, socket, eventFlag, claude.PostToolUse)
	}
	// waitPolls waits for n more questions.
	waitPolls := func(n int) {
		t.Helper()
		target := api.questions() + n
		streamtest.WaitFor(t, "the questions", func() bool { return api.questions() >= target })
	}

	setHeadsUpEvery(t, 30*time.Millisecond)
	api.set(answer(item("other", "other", "a.go"), item("other:agent:x", "other", "a.go"), item("third:agent:y", "third", "b.go")))
	socket, stop := start()
	streamtest.WaitFor(t, "the heads-ups", func() bool { return len(told()) == 2 })
	waitPolls(2)
	if got := told(); len(got) != 2 || !strings.Contains(got[0], `"a.go"`) || !strings.Contains(got[0], "(session other)") ||
		!strings.Contains(got[1], `"b.go"`) || !strings.Contains(got[1], "(session third:agent:y)") {
		t.Fatalf("told %q", got)
	}
	out := hook(socket)
	if !strings.Contains(out, `\"a.go\"`) || !strings.Contains(out, `\"b.go\"`) || strings.Count(out, "also edited") != 2 {
		t.Fatalf("the hook printed %q", out)
	}
	if out := hook(socket); out != "" {
		t.Fatalf("the hook printed again: %q", out)
	}

	// A new family's overlap that is gone before the agent's next step is
	// told to the person but not to the agent.
	api.set(answer(item("other", "other", "a.go"), item("fourth", "fourth", "c.go")))
	streamtest.WaitFor(t, "the new heads-up", func() bool { return len(told()) == 3 })
	api.set(answer(item("other", "other", "a.go")))
	waitPolls(2)
	if out := hook(socket); out != "" {
		t.Fatalf("the hook told of a session that is gone: %q", out)
	}
	stop()

	// A restart, with the same answer: nothing is told again.
	before := len(told())
	socket, stop = start()
	defer stop()
	waitPolls(3)
	if got := len(told()); got != before {
		t.Fatalf("a restart told again: %q", told()[before:])
	}
	if out := hook(socket); out != "" {
		t.Fatalf("a restart gave the agent %q again", out)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	for i, s := range api.asked {
		if s != root || api.auth[i] != "Bearer tok-1" {
			t.Fatalf("asked about %q with %q", s, api.auth[i])
		}
	}
}
