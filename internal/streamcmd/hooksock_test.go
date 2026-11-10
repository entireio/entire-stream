//go:build unix

package streamcmd

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	socketFlag = "--socket"
	eventFlag  = "--event"
)

// servedHeadsUp is a heads-up with answer polled, served on a socket in a
// new socket folder.
func servedHeadsUp(t *testing.T, answer ...livestream.Overlap) (*hookSocket, *headsUp) {
	t.Helper()
	src := &fakeOverlaps{answer: answer}
	var lines []string
	h := newTestHeadsUp(src, &lines)
	h.poll(t.Context())
	sock, err := listenHook(filepath.Join(shortTempDir(t), "entire-stream"), "/repo", "s1")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); sock.serve(h) }()
	t.Cleanup(func() { sock.close(); <-done })
	return sock, h
}

// mainAgentInput is a PostToolUse hook's input in the main agent (no
// agent_id) and subagentInput one in a subagent.
const (
	mainAgentInput = `{"session_id":"s1","hook_event_name":"PostToolUse","tool_name":"Write","tool_input":{"file_path":"a.go"}}`
	subagentInput  = `{"session_id":"s1","hook_event_name":"PostToolUse","tool_name":"Write","agent_id":"a1b2","agent_type":"Explore"}`
)

// hookOutput runs the subcommand as a hook in the main agent would and
// returns what it printed.
func hookOutput(t *testing.T, args ...string) string {
	t.Helper()
	return hookOutputWith(t, strings.NewReader(mainAgentInput), args...)
}

// hookOutputWith is hookOutput with in as the hook's input.
func hookOutputWith(t *testing.T, in io.Reader, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	if err := Run(t.Context(), append([]string{headsUpCmd}, args...), in, &out, &out); err != nil {
		t.Fatalf("heads-up failed: %v", err)
	}
	return out.String()
}

// A PostToolUse hook in a subagent, or whose input can't be read in time
// or isn't Claude's, prints nothing and takes nothing: the note stays
// queued for the main agent, whose next hook gives it.
func TestHookInASubagentLeavesTheNote(t *testing.T) {
	t.Parallel()
	sock, h := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	post := []string{socketFlag, sock.path, eventFlag, claude.PostToolUse}
	stalled, w := io.Pipe() // a stdin that never ends
	t.Cleanup(func() { _ = w.Close() })
	start := time.Now()
	if out := hookOutputWith(t, stalled, post...); out != "" {
		t.Fatalf("a stalled input printed %q", out)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("a stalled input held the hook %v", took)
	}
	for name, input := range map[string]string{
		"subagent":     subagentInput,
		"empty":        "",
		"not json":     "{",
		"not object":   `["agent_id"]`,
		"bad agent_id": `{"agent_id":1}`,
		"too long":     `{"x":"` + strings.Repeat("x", claude.MaxHookInput) + `"}`,
	} {
		if out := hookOutputWith(t, strings.NewReader(input), post...); out != "" {
			t.Errorf("%s: printed %q", name, out)
		}
	}
	// A main agent launched with --agent has an agent_id too: its name
	// tells it from a subagent.
	named := `{"agent_id":"m1","agent_type":"reviewer"}`
	if out := hookOutputWith(t, strings.NewReader(named), append(post, mainAgentFlag, "planner")...); out != "" {
		t.Fatalf("another agent's hook printed %q", out)
	}
	if text, _ := h.pending(); !strings.Contains(text, `"a.go"`) {
		t.Fatalf("the note is no longer queued: %q", text)
	}
	if out := hookOutputWith(t, strings.NewReader(named), append(post, mainAgentFlag, "reviewer")...); !strings.Contains(out, `\"a.go\"`) {
		t.Fatalf("the --agent main agent's hook printed %q", out)
	}
	// Marked given once the socket has read the acknowledgement.
	waitFor(t, "the note given", func() bool { text, _ := h.pending(); return text == "" })
}

// UserPromptSubmit (which never fires in a subagent) doesn't need its
// input: one that never ends still gets the note.
func TestPromptHookIgnoresItsInput(t *testing.T) {
	t.Parallel()
	sock, _ := servedHeadsUp(t, overlap("o1", "o1", "bob", "a.go", time.Minute, false))
	stalled, w := io.Pipe()
	t.Cleanup(func() { _ = w.Close() })
	if out := hookOutputWith(t, stalled, socketFlag, sock.path, eventFlag, claude.UserPromptSubmit); !strings.Contains(out, `\"a.go\"`) {
		t.Fatalf("printed %q", out)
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
	dir := filepath.Join(shortTempDir(t), "entire-stream")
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
	dir := filepath.Join(shortTempDir(t), "entire-stream")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A file where the socket would be is neither read nor replaced.
	path := socketPath(dir, "/repo", "s1")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out := hookOutput(t, socketFlag, path, eventFlag, claude.UserPromptSubmit); out != "" {
		t.Fatalf("printed %q", out)
	}
	if _, err := listenHook(dir, "/repo", "s1"); err == nil {
		t.Fatal("replaced a file that is not a socket")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "x" {
		t.Fatalf("the file: %q, %v", data, err)
	}
}

func TestSocketPathIsBounded(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(shortTempDir(t), strings.Repeat("d", 100))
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
	dir := filepath.Join(shortTempDir(t), "entire-stream")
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
	if other := socketPath(dir, "/other", id); other == sock.path {
		t.Fatal("two checkouts share a socket")
	}
	// A stale socket (a crashed run's: its file left behind) is replaced.
	ul, ok := sock.ln.(*net.UnixListener)
	if !ok {
		t.Fatalf("listener %T", sock.ln)
	}
	ul.SetUnlinkOnClose(false)
	_ = ul.Close()
	again, err := listenHook(dir, "/repo", id)
	if err != nil {
		t.Fatalf("listening over a stale socket: %v", err)
	}
	again.close()
	if _, err := os.Lstat(again.path); !os.IsNotExist(err) {
		t.Fatalf("the socket is still there: %v", err)
	}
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
		if got := socketDir(); got != want {
			t.Errorf("XDG_RUNTIME_DIR=%q: socketDir() = %s, want %s", xdg, got, want)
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
	if err := runHeadsUp([]string{socketFlag, sock.path, eventFlag, claude.UserPromptSubmit}, strings.NewReader(""), failingWriter{}); err != nil {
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
	const agent = "my 'rev'" // claude --agent "my 'rev'"
	args, err := withHeadsUp(nil, "/", headsUpHooks(link, sock.path, agent), "")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(args[1]), &settings); err != nil {
		t.Fatal(err)
	}
	// The PostToolUse one, with the main agent's name, in that agent.
	command := settings.Hooks[claude.PostToolUse][0].Hooks[0].Command
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", command)
	cmd.Stdin = strings.NewReader(`{"agent_id":"m1","agent_type":"my 'rev'"}`)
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
	dir := filepath.Join(shortTempDir(t), "entire-stream")
	live, err := listenHook(dir, "/repo", "live")
	if err != nil {
		t.Fatal(err)
	}
	defer live.close()
	own := socketPath(dir, "/repo", "own")
	// A socket left by a killed run: its file stays, no one listens.
	stale := socketPath(dir, "/repo", "stale")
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
