// Package streamtest is test support for internal/stream and its packages:
// a checkout, a fake entire, fake agents on PATH (WritingClaude, WritingPi,
// WritingDroid, WritingCursor, NewFakeOpenCode) and their session files, an
// httptest model of entire-api's ingest, and checks of the status logs. Only tests import it.
package streamtest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// The commands' environment and state paths, as agentrun and the agent
// packages define them (streamtest can't import them: agentrun's own tests
// use it).
const (
	logsDir         = ".entire/tmp/logs"
	streamsDir      = ".entire/tmp/streams"
	apiEnv          = "ENTIRE_STREAM_API"
	repoIDEnv       = "ENTIRE_STREAM_REPO_ID"
	piSessionDirEnv = "PI_CODING_AGENT_SESSION_DIR"
	// Cursor's: entire stream cursor refuses CURSOR_DATA_DIR, and finds its
	// session list in CURSOR_CONFIG_DIR, else $XDG_CONFIG_HOME/cursor.
	cursorDataDirEnv   = "CURSOR_DATA_DIR"
	cursorConfigDirEnv = "CURSOR_CONFIG_DIR"
	xdgConfigHomeEnv   = "XDG_CONFIG_HOME"
)

// The agents' homes in the environment, as each agent (and its package in
// entire stream) reads them.
const (
	ClaudeHomeEnv = "CLAUDE_CONFIG_DIR"
	PiHomeEnv     = "PI_CODING_AGENT_DIR"
	DroidHomeEnv  = "FACTORY_HOME_OVERRIDE"
	CodexHomeEnv  = "CODEX_HOME"
)

// repoID is the repo the commands stream to in tests (ENTIRE_STREAM_REPO_ID).
const repoID = "01M5CMNQ3J4T730J7VG190KSD0"

const claudeCmd = "claude"

// Checkout is a new git checkout, away from the developer's git config and
// home. Tests using it don't run in parallel: git inherits the environment.
func Checkout(t *testing.T) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	return dir
}

// Script writes an executable shell script into a new directory, or skips
// the test where shell scripts don't run (skipShellScripts).
func Script(t *testing.T, name, body string) string {
	t.Helper()
	skipShellScripts(t)
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// fakeEntire prints a token for `entire [--context X] auth token`.
func fakeEntire(t *testing.T, api string) string {
	t.Helper()
	return Script(t, "entire", `for a in "$@"; do
	[ "$a" = token ] && { echo tok-SECRET-123; exit 0; }
	[ "$a" = view ] && { echo '{"repoId":"`+repoID+`","apiUrl":"`+api+`"}'; exit 0; }
done
echo "unexpected $*" >&2; exit 2
`)
}

// LiveEnv is the environment `entire stream` runs in: the current folder is
// dir, a fake entire and fakeClaude (unless "") are first on PATH, Claude's
// home is home (and Droid's, Codex's and OpenCode's data folder are inside it), Cursor's environment is cleared,
// and the stream goes to api, as ENTIRE_STREAM_API and ENTIRE_STREAM_REPO_ID
// say and the fake entire's login resolves too (ViaLogin). Tests using it
// don't run in parallel.
func LiveEnv(t *testing.T, dir, fakeClaude, api, home string) {
	t.Helper()
	path := filepath.Dir(fakeEntire(t, api))
	if fakeClaude != "" {
		path = filepath.Dir(fakeClaude) + string(os.PathListSeparator) + path
	}
	t.Setenv("PATH", path+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(ClaudeHomeEnv, home)
	t.Setenv(DroidHomeEnv, filepath.Join(home, "factory-home")) // never the developer's own
	t.Setenv(CodexHomeEnv, filepath.Join(home, "codex-home"))   // nor Codex's
	t.Setenv(xdgDataHomeEnv, filepath.Join(home, "data-home"))  // nor OpenCode's
	CursorEnv(t)                                                // never the developer's Cursor folders
	// Not run by an agent, even when the tests are (an agent's command for
	// its own session takes another path): the agents' markers are cleared.
	// Nor through the Entire CLI: with its version set and an agent above
	// the tests (they run in one), a launch reads as that agent's run whose
	// marker an older CLI dropped.
	for _, name := range []string{"CLAUDECODE", "CLAUDE_CODE_SESSION_ID", "CLAUDE_PID", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "CODEX_SANDBOX", "OPENCODE", "OPENCODE_SESSION_ID", "OPENCODE_PID", "PI_CODING_AGENT", "PI_SESSION_ID", "ENTIRE_CLI_VERSION"} {
		t.Setenv(name, "")
	}
	t.Setenv(apiEnv, api)
	t.Setenv(repoIDEnv, repoID)
	t.Chdir(dir)
}

// ViaLogin clears LiveEnv's target overrides: the stream goes to api as the
// fake entire's login resolves it (entire repo view), the one target an
// agent's own session streams to.
func ViaLogin(t *testing.T) {
	t.Helper()
	t.Setenv(apiEnv, "")
	t.Setenv(repoIDEnv, "")
}

// SyncBuffer is one buffer shared by stdout and stderr, so their order is
// kept.
type SyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *SyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *SyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// StatusLogs returns what the checkout dir's status logs hold, all of them
// (and those moved aside) one after the other: where every status line goes.
func StatusLogs(t *testing.T, dir string) string {
	t.Helper()
	logs := filepath.Join(dir, logsDir)
	entries, err := os.ReadDir(logs)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(logs, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		all.Write(data)
	}
	return all.String()
}

// CheckRunLog checks that the run of program on the checkout dir, which
// printed out, printed no status (it went well), and that its log is in the
// checkout's logs folder, named after the session (<program>-<id>.log),
// private and starts with the build's version and the run's pid. It returns
// the log's path.
func CheckRunLog(t *testing.T, dir, out, program, sessionID string, version string) string {
	t.Helper()
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "details: ") {
		t.Errorf("the run printed status:\n%s", out)
	}
	logPath := filepath.Join(repo, logsDir, program+"-"+sessionID+".log")
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("the session's log: %v", err)
	}
	if first, _, _ := strings.Cut(string(data), "\n"); !strings.Contains(first, " entire-stream "+version+" (pid ") {
		t.Errorf("status log starts %q, want the build's version", first)
	}
	if info, err := os.Stat(logPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("status log mode: %v %v", info, err)
	}
	return logPath
}

// AppendTo appends lines to path, creating it and its folder.
func AppendTo(t *testing.T, path string, lines ...string) {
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

// WaitFor waits up to 10 s for ok.
func WaitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Event kinds the ingest stores.
const (
	KindOpen   = "session.open"
	KindClose  = "session.close"
	KindConfig = "config"
)

// Ingest is a minimal entire-api live-session ingest: it stores each
// session's events in order, drops duplicates, acks them, and records the
// streams they came on and every request body. A new stream of a session
// replaces its events, as the server's newer stream does.
type Ingest struct {
	mu       sync.Mutex
	kinds    map[string][]string          // by session ID, the current stream's
	bodies   map[string][]json.RawMessage // by session ID, the current stream's
	streams  map[string][]string          // by session ID, each stream ID once
	requests [][]byte                     // every request body received, in order
	// closeDelay holds back a request carrying session.close this long
	// before storing and acking it; one the client gives up on meanwhile
	// (its request cancelled: livestream's Stop, which follows a flush
	// given up on) stores nothing (DelayClose).
	sessionApproval map[string]string
	approvalStatus  string
	closeDelay      time.Duration
}

// ingestEvent is one event of a request to the ingest.
type ingestEvent struct {
	Seq  int             `json:"seq"`
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
}

// DelayClose makes the ingest answer a request carrying session.close only
// after d, as a slow server does: a client that stops waiting meanwhile
// leaves the session open.
func (in *Ingest) DelayClose(d time.Duration) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.closeDelay = d
}

func NewIngest(t *testing.T) (*Ingest, string) {
	t.Helper()
	in := &Ingest{sessionApproval: map[string]string{}, approvalStatus: "approved", kinds: map[string][]string{}, bodies: map[string][]json.RawMessage{}, streams: map[string][]string{}}
	mux := http.NewServeMux()
	scopes := map[string]map[string]string{}
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/approvals", func(w http.ResponseWriter, r *http.Request) {
		in.mu.Lock()
		defer in.mu.Unlock()
		var scope map[string]string
		if err := json.NewDecoder(r.Body).Decode(&scope); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		approvalID := fmt.Sprintf("00000000-0000-4000-8000-%012x", len(scopes)+1)
		scopes[approvalID] = scope
		if err := json.NewEncoder(w).Encode(map[string]string{"id": approvalID}); err != nil {
			t.Log(err)
		}
	})
	mux.HandleFunc("GET /api/v1/repos/{repo}/stream/approvals/{id}", func(w http.ResponseWriter, r *http.Request) {
		in.mu.Lock()
		defer in.mu.Unlock()
		scope := scopes[r.PathValue("id")]
		if scope == nil {
			http.NotFound(w, r)
			return
		}
		scope["status"] = in.approvalStatus
		if status := in.sessionApproval[scope["session"]]; status != "" {
			scope["status"] = status
		}
		if err := json.NewEncoder(w).Encode(scope); err != nil {
			t.Log(err)
		}
	})
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []ingestEvent `json:"events"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || json.Unmarshal(body, &req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		delay := in.closeDelay
		in.mu.Unlock()
		if delay > 0 && slices.ContainsFunc(req.Events, func(e ingestEvent) bool { return e.Kind == KindClose }) {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return // given up on: nothing stored
			}
		}
		in.mu.Lock()
		defer in.mu.Unlock()
		in.requests = append(in.requests, body)
		id, stream := r.PathValue("session"), r.PathValue("stream")
		if streams := in.streams[id]; len(streams) == 0 || streams[len(streams)-1] != stream {
			in.streams[id] = append(in.streams[id], stream)
			in.kinds[id], in.bodies[id] = nil, nil
		}
		for _, e := range req.Events {
			if e.Seq == len(in.kinds[id])+1 {
				in.kinds[id] = append(in.kinds[id], e.Kind)
				in.bodies[id] = append(in.bodies[id], e.Body)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int{"ack": len(in.kinds[id])}) //nolint:errcheck // the client retries
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return in, srv.URL
}

func (in *Ingest) Stored(id string) []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]string(nil), in.kinds[id]...)
}

// Received returns every request body the ingest got.
func (in *Ingest) Received() [][]byte {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.requests)
}

// Events returns session id's stored event bodies (its current stream's),
// each with its kind at the same index of Stored.
func (in *Ingest) Events(id string) []json.RawMessage {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.bodies[id])
}

// StreamIDs returns the streams session id's events came on.
func (in *Ingest) StreamIDs(id string) []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]string(nil), in.streams[id]...)
}

// IDs returns the sessions the ingest has events of.
func (in *Ingest) IDs() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	var ids []string
	for id := range in.kinds {
		ids = append(ids, id)
	}
	return ids
}

// FakeRun is an agent's command (entire stream claude, pi, droid or cursor)
// with a fake agent (WritingClaude, WritingPi, WritingDroid, WritingCursor).
type FakeRun struct {
	Command  string   // the agent's command: entire stream <Command>
	Args     []string // the command's arguments, without the agent's after --
	Home     string   // the agent's home
	ArgsFile string   // the agent's arguments, one per line, once it ran
}

// AgentArgs returns the arguments the fake agent ran with, or nil when it
// didn't run.
func (r FakeRun) AgentArgs(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(r.ArgsFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// holdEnv makes HoldHelper, run as a process of its own, claim a session:
// "<state dir>\n<session ID>\n<holder>".
const holdEnv = "ENTIRE_STREAM_TEST_HOLD"

// HoldHelper is the body of a package's TestHoldSessionHelper, which
// HoldSession runs as a process of its own: with holdEnv set, it claims the
// session as another `entire stream` would, says "held" and keeps it until
// its stdin closes; else the test is skipped.
func HoldHelper(t *testing.T) {
	spec, ok := os.LookupEnv(holdEnv)
	if !ok {
		t.Skip("a helper process for HoldSession")
	}
	parts := strings.SplitN(spec, "\n", 3)
	c := livestream.NewClient(livestream.Config{StateDir: parts[0], Holder: parts[2]})
	defer c.Close()
	if err := c.Claim(parts[1]); err != nil {
		t.Fatal(err)
	}
	fmt.Println("held")
	_, _ = io.Copy(io.Discard, os.Stdin) //nolint:errcheck // stdin closing is the signal
}

// HoldSession runs a process of its own that claims session id in the
// checkout dir's stream state as holder, until the test ends: the test
// binary's TestHoldSessionHelper, which calls HoldHelper. It returns its
// pid.
func HoldSession(t *testing.T, dir, id, holder string) int {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHoldSessionHelper$")
	cmd.Env = append(os.Environ(), holdEnv+"="+filepath.Join(dir, streamsDir)+"\n"+id+"\n"+holder)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Wait() //nolint:errcheck // it exits once its stdin closes
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "held\n" {
		t.Fatalf("the holder said %q, %v", line, err)
	}
	return cmd.Process.Pid
}

// KindRecords is the kind of the events that carry transcript records.
const KindRecords = "records"

const cursorCmd = "cursor"

// OptIn makes checkout dir one whose agents may stream their own session:
// it sets the opt-in in its own git config (agentrun.OptInKey), as
// `entire stream init-agents` does.
func OptIn(t *testing.T, dir string) {
	t.Helper()
	if out, err := exec.CommandContext(t.Context(), "git", "-C", dir, "config", "--local", "entire-stream.ownsession", "true").CombinedOutput(); err != nil {
		t.Fatalf("opt in: %v\n%s", err, out)
	}
}

func (in *Ingest) SetApproval(status string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.approvalStatus = status
}

func (in *Ingest) SetSessionApproval(session, status string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.sessionApproval[session] = status
}
