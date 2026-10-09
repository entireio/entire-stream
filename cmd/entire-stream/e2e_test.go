package main

// End-to-end: the built entire-stream binary captures a session, sends it to
// the built acp-debug-server, and the server's parsed transcript is checked.
// No real agent runs: a fake Codex daemon replays native traffic recorded
// from a real TUI (testdata/stream/codex-*.jsonl), and Claude is simulated by
// writing a recorded transcript (testdata/stream/claude-transcript.jsonl)
// and invoking the real `entire-stream hook claude` command as Claude would.
// The browser rendering itself is not covered (it needs a browser).

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const (
	codexThread   = "01a11b6f-7629-72d3-a1ed-e736aa8fe0fc"
	claudeSession = "a150ab68-0884-4cdc-86b0-22a87daff520"
)

type e2e struct {
	t      *testing.T
	bin    string // entire-stream
	server string // ACP endpoint
	stop   func() // kills the server
	env    []string
	root   string // repository root
}

func newE2E(t *testing.T) *e2e {
	t.Helper()
	if testing.Short() {
		t.Skip("end-to-end test: builds and runs binaries")
	}
	if runtime.GOOS == "windows" {
		t.Skip("Unix sockets and shell stand-ins")
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binDir+string(os.PathSeparator), "./cmd/entire-stream", "./cmd/acp-debug-server")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	// Short private directory: Unix socket paths are limited to ~104 bytes.
	run, err := os.MkdirTemp("/tmp", "es-e2e-") //nolint:usetesting // t.TempDir paths are too long for Unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(run) })
	if err := os.Chmod(run, 0o700); err != nil {
		t.Fatal(err)
	}
	e := &e2e{t: t, bin: filepath.Join(binDir, "entire-stream"), root: root,
		env: append(os.Environ(), "ENTIRE_STREAM_RUN_DIR="+run, "PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"))}

	srv := exec.CommandContext(t.Context(), filepath.Join(binDir, "acp-debug-server"), "--addr", "127.0.0.1:0", "--compact")
	out, err := srv.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	srv.Stderr = io.Discard
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	e.stop = func() {
		_ = srv.Process.Kill() //nolint:errcheck // may already have exited
		_ = srv.Wait()         //nolint:errcheck // killed on purpose
	}
	t.Cleanup(e.stop)
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		if m := regexp.MustCompile(`listening on (http://\S+/acp)`).FindStringSubmatch(sc.Text()); m != nil {
			e.server = m[1]
			break
		}
	}
	if e.server == "" {
		t.Fatal("acp-debug-server did not start")
	}
	go func() { _, _ = io.Copy(io.Discard, out) }() //nolint:errcheck // drains the log until the server exits
	return e
}

// proc is one running `entire-stream <ref> --plain`.
type proc struct {
	cmd    *exec.Cmd
	mu     sync.Mutex
	output strings.Builder
	lines  chan string
	done   chan error
}

func (e *e2e) start(ref string) *proc {
	e.t.Helper()
	s := &proc{cmd: exec.CommandContext(e.t.Context(), e.bin, ref, "--server", e.server, "--plain"), lines: make(chan string, 1000), done: make(chan error, 1)}
	s.cmd.Env = e.env
	out, err := s.cmd.StdoutPipe()
	if err != nil {
		e.t.Fatal(err)
	}
	s.cmd.Stderr = s.cmd.Stdout
	if err := s.cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			s.mu.Lock()
			s.output.WriteString(sc.Text() + "\n")
			s.mu.Unlock()
			select {
			case s.lines <- sc.Text():
			default:
			}
		}
		s.done <- s.cmd.Wait()
	}()
	e.t.Cleanup(func() { _ = s.cmd.Process.Kill() }) //nolint:errcheck // usually exited already
	return s
}

func (s *proc) text() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.output.String()
}

// waitFor waits for an output line containing want and returns it.
func (s *proc) waitFor(t *testing.T, want string) string {
	t.Helper()
	deadline := time.After(15 * time.Second)
	for {
		select {
		case l := <-s.lines:
			if strings.Contains(l, want) {
				return l
			}
		case <-deadline:
			t.Fatalf("no %q in output:\n%s", want, s.text())
		}
	}
}

// exit waits for the process to end and returns its exit code.
func (s *proc) exit(t *testing.T) int {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("stream did not exit:\n%s", s.text())
	}
	return s.cmd.ProcessState.ExitCode()
}

func (s *proc) remoteID(t *testing.T) string {
	t.Helper()
	return strings.TrimSpace(strings.SplitN(s.waitFor(t, "remote ID: "), "remote ID: ", 2)[1])
}

type sample struct {
	Messages []struct {
		Role      string `json:"role"`
		Content   string `json:"content"`
		ToolCalls []struct {
			Name   string         `json:"name"`
			Input  map[string]any `json:"input"`
			Result *struct {
				Type string `json:"type"`
			} `json:"result"`
		} `json:"toolCalls"`
	} `json:"messages"`
}

// transcript polls the server's parsed transcript until ok accepts it.
func (e *e2e) transcript(remote string, ok func(sample) bool) sample {
	e.t.Helper()
	url := strings.TrimSuffix(e.server, "/acp") + "/debug/transcript?session=" + remote
	var s sample
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		resp, err := http.Get(url) //nolint:noctx // test polling a local server
		if err != nil {
			continue
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			continue
		}
		s = sample{}
		if json.Unmarshal(b, &s) == nil && ok(s) {
			return s
		}
	}
	e.t.Fatalf("transcript never matched; last: %+v", s)
	return s
}

func (e *e2e) turnEnds(remote string) []string {
	e.t.Helper()
	resp, err := http.Get(strings.TrimSuffix(e.server, "/acp") + "/debug/sessions") //nolint:noctx // local test server
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var sessions []struct {
		SessionID string `json:"sessionId"`
		Turns     []struct {
			StopReason string `json:"stopReason"`
		} `json:"turns"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&sessions); err != nil {
		e.t.Fatal(err)
	}
	var out []string
	for _, s := range sessions {
		if s.SessionID == remote {
			for _, t := range s.Turns {
				out = append(out, t.StopReason)
			}
		}
	}
	return out
}

func users(s sample) []string {
	var out []string
	for _, m := range s.Messages {
		if m.Role == "user" {
			out = append(out, m.Content)
		}
	}
	return out
}

// ---- Codex: a fake daemon replaying a recorded session ----

// fakeDaemon serves the daemon protocol on a Unix socket and, once the
// observer subscribes, replays everything the recording received after its
// own thread/resume. A `codex` stand-in on PATH points the plugin at it.
type fakeDaemon struct {
	mu      sync.Mutex
	methods []string
}

func (e *e2e) codexDaemon(fixture string, extra ...string) *fakeDaemon {
	e.t.Helper()
	var resume json.RawMessage
	var replay [][]byte
	f, err := os.Open(filepath.Join(e.root, "testdata/stream", fixture))
	if err != nil {
		e.t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var l struct {
			Dir string          `json:"dir"`
			Msg json.RawMessage `json:"msg"`
		}
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			e.t.Fatal(err)
		}
		switch {
		case l.Dir == "resume":
			resume = l.Msg
		case l.Dir == "in" && resume != nil:
			replay = append(replay, l.Msg)
		}
	}
	for _, m := range extra {
		replay = append(replay, []byte(m))
	}

	dir, err := os.MkdirTemp("/tmp", "es-d-") // short path for a Unix socket
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock) //nolint:noctx // test listener
	if err != nil {
		e.t.Fatal(err)
	}
	d := &fakeDaemon{}
	hs := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		ctx := context.Background()
		for {
			_, b, err := c.Read(ctx)
			if err != nil {
				return
			}
			var m struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(b, &m) != nil {
				return // not JSON-RPC: hang up like a daemon would
			}
			d.mu.Lock()
			d.methods = append(d.methods, m.Method)
			d.mu.Unlock()
			if len(m.ID) == 0 {
				continue
			}
			result := `{}`
			switch m.Method {
			case "thread/loaded/list":
				result = `{"data":["` + codexThread + `"]}`
			case "thread/read":
				result = `{"thread":{"id":"` + codexThread + `","cwd":"/work/demo-codex","status":{"type":"idle"}}}`
			case "thread/resume":
				result = string(resume)
			case "thread/unsubscribe":
				result = `{"status":"unsubscribed"}`
			}
			if c.Write(ctx, websocket.MessageText, []byte(`{"id":`+string(m.ID)+`,"result":`+result+`}`)) != nil {
				return
			}
			if m.Method == "thread/resume" {
				go func() {
					for _, msg := range replay {
						if c.Write(ctx, websocket.MessageText, msg) != nil {
							return
						}
					}
				}()
			}
		}
	})}
	go func() { _ = hs.Serve(ln) }() //nolint:errcheck // ends with ErrServerClosed at cleanup
	e.t.Cleanup(func() { hs.Close() })

	stand := filepath.Join(filepath.Dir(e.bin), "codex")
	script := fmt.Sprintf("#!/bin/sh\necho '{\"status\":\"running\",\"socketPath\":%q,\"cliVersion\":\"test\",\"appServerVersion\":\"fake\"}'\n", sock)
	if err := os.WriteFile(stand, []byte(script), 0o755); err != nil {
		e.t.Fatal(err)
	}
	return d
}

func (d *fakeDaemon) saw(method string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, m := range d.methods {
		if m == method {
			return true
		}
	}
	return false
}

func TestE2ECodexAttachedSessionAndServerLoss(t *testing.T) {
	e := newE2E(t)
	e.codexDaemon("codex-attached.jsonl")
	s := e.start("codex:" + codexThread)
	remote := s.remoteID(t)

	got := e.transcript(remote, func(s sample) bool { return len(users(s)) == 6 && len(s.Messages) >= 12 })
	u := users(got)
	if !strings.HasPrefix(u[0], "Run `go test ./...`") || strings.Contains(strings.Join(u, "|"), "HISTORY-MARKER") {
		t.Fatalf("user prompts: %q", u)
	}
	var answers []string
	results := map[string]string{}
	for _, m := range got.Messages {
		if m.Role == "assistant" && m.Content != "" {
			answers = append(answers, m.Content)
		}
		for _, tc := range m.ToolCalls {
			if tc.Result != nil {
				results[fmt.Sprint(tc.Input["command"])] = tc.Result.Type
			}
		}
	}
	all := strings.Join(answers, "\n")
	if n := strings.Count(all, "Created `NOTES.txt` containing the single line `approved-write`."); n != 1 {
		t.Errorf("final answer shown %d times", n)
	}
	if results["/bin/zsh -lc 'go test ./...'"] != "error" || results["/bin/zsh -lc 'rm NOTES.txt'"] != "error" ||
		results[`/bin/zsh -lc "printf '%s\\n' 'approved-write' > NOTES.txt"`] != "text" {
		t.Errorf("tool results: %v", results)
	}
	if ends := strings.Join(e.turnEnds(remote), ","); ends != "end_turn,end_turn,cancelled,end_turn,end_turn,end_turn" {
		t.Errorf("turn ends: %s", ends)
	}

	// The server goes away: the stream fails visibly and exits non-zero.
	e.stop()
	if code := s.exit(t); code != 1 || !strings.Contains(s.text(), "ERROR / INCOMPLETE") {
		t.Fatalf("exit %d after server loss:\n%s", code, s.text())
	}
}

func TestE2ECodexMidTurnAttachAndStop(t *testing.T) {
	e := newE2E(t)
	d := e.codexDaemon("codex-midturn.jsonl")
	// An id that is neither a known Claude session nor a loaded thread.
	unknown := exec.CommandContext(t.Context(), e.bin, "0000-not-a-session", "--server", e.server, "--plain")
	unknown.Env = e.env
	if out, err := unknown.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("no session 0000-not-a-session found")) {
		t.Fatalf("unknown session: %v %s", err, out)
	}
	s := e.start(codexThread) // a bare id: found among the daemon's loaded threads
	remote := s.remoteID(t)
	s.waitFor(t, "turn active (started before attach; excluded)")

	got := e.transcript(remote, func(s sample) bool { return len(users(s)) >= 1 && len(s.Messages) >= 2 })
	for _, m := range got.Messages {
		if m.Content == "finished" { // the late answer of the turn running at attach
			t.Fatalf("the turn in progress at attach leaked: %+v", got)
		}
	}
	if u := users(got); !strings.HasPrefix(u[0], "NEXT-TURN-MARKER") {
		t.Fatalf("first streamed prompt: %q", u)
	}

	// Stop from another terminal: only the observer detaches.
	stop := exec.CommandContext(t.Context(), e.bin, "stop", codexThread)
	stop.Env = e.env
	if out, err := stop.CombinedOutput(); err != nil {
		t.Fatalf("stop: %v %s", err, out)
	}
	if code := s.exit(t); code != 0 || !d.saw("thread/unsubscribe") {
		t.Fatalf("exit %d, unsubscribed=%v:\n%s", code, d.saw("thread/unsubscribe"), s.text())
	}
	if d.saw("") { // a message without a method is a response
		t.Fatal("the observer answered a daemon request")
	}
}

// ---- Claude: a transcript written as Claude would, plus the real hook ----

func TestE2EClaudeNextTurnOnly(t *testing.T) {
	e := newE2E(t)
	b, err := os.ReadFile(filepath.Join(e.root, "testdata/stream/claude-transcript.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.SplitAfter(string(b), "\n")
	transcript := filepath.Join(t.TempDir(), claudeSession+".jsonl")
	write := func(s string) {
		f, err := os.OpenFile(transcript, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.WriteString(s); err != nil {
			t.Fatal(err)
		}
	}
	hook := func(event, promptID string, extra string) {
		t.Helper()
		payload := fmt.Sprintf(`{"hook_event_name":%q,"session_id":%q,"transcript_path":%q,"cwd":"/work/demo-claude","prompt_id":%q%s}`,
			event, claudeSession, transcript, promptID, extra)
		cmd := exec.CommandContext(t.Context(), e.bin, "hook", "claude")
		cmd.Env = e.env
		cmd.Stdin = strings.NewReader(payload)
		start := time.Now()
		if out, err := cmd.CombinedOutput(); err != nil || len(out) != 0 {
			t.Fatalf("hook %s: %v %q", event, err, out)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("hook %s took %s", event, d)
		}
	}

	// History (turn 1) and turn 2 still running at attach, its last record
	// half written.
	hook("SessionStart", "", "")
	write(strings.Join(lines[0:7], "") + lines[7][:len(lines[7])/2])
	s := e.start(claudeSession) // a bare id: found among the sessions the hooks saw
	remote := s.remoteID(t)
	s.waitFor(t, "WAITING FOR NEXT TURN")
	if !strings.Contains(s.text(), "claude:"+claudeSession) {
		t.Fatalf("bare id not resolved to Claude:\n%s", s.text())
	}

	// Turn 3's prompt hook arrives while turn 2's last records are still
	// being written: they land after the hook, before turn 3's own records,
	// and must not be streamed.
	hook("UserPromptSubmit", "3e6abe48-9bcc-43d1-9dd2-1b66ea47d54f", `,"prompt":"Use the Bash tool to run: sleep 15"`)
	s.waitFor(t, "stream: STREAMING")
	write(lines[7][len(lines[7])/2:] + strings.Join(lines[8:15], ""))
	hook("PostToolBatch", "3e6abe48-9bcc-43d1-9dd2-1b66ea47d54f", "")
	// As observed in T2, Stop fires before the final answer is written.
	hook("Stop", "3e6abe48-9bcc-43d1-9dd2-1b66ea47d54f", "")
	time.Sleep(150 * time.Millisecond)
	write(strings.Join(lines[15:18], ""))

	got := e.transcript(remote, func(s sample) bool { return len(s.Messages) >= 3 })
	u := users(got)
	if len(u) != 1 || !strings.HasPrefix(u[0], "Use the Bash tool to run: sleep 15") {
		t.Fatalf("only the new prompt should stream; got %q", u)
	}
	var tools []string
	var answer strings.Builder
	for _, m := range got.Messages {
		if m.Role == "assistant" && m.Content != "" {
			answer.WriteString(m.Content)
		}
		for _, tc := range m.ToolCalls {
			if tc.Result != nil {
				tools = append(tools, fmt.Sprint(tc.Input["command"])+"="+tc.Result.Type)
			}
		}
	}
	if strings.Join(tools, ",") != "sleep 15 && echo done-sleeping=text" || !strings.Contains(answer.String(), "finished") {
		t.Fatalf("tools %v answer %q", tools, answer.String())
	}
	if ends := e.turnEnds(remote); len(ends) != 1 || ends[0] != "end_turn" {
		t.Fatalf("turn ends %v", ends)
	}

	// A second stream of the same session is refused; stop ends this one.
	dup := exec.CommandContext(t.Context(), e.bin, "claude:"+claudeSession, "--server", e.server, "--plain")
	dup.Env = e.env
	if out, err := dup.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("already being streamed")) {
		t.Fatalf("duplicate stream: %s", out)
	}
	stop := exec.CommandContext(t.Context(), e.bin, "stop", claudeSession)
	stop.Env = e.env
	if out, err := stop.CombinedOutput(); err != nil {
		t.Fatalf("stop: %v %s", err, out)
	}
	if code := s.exit(t); code != 0 || !strings.Contains(s.text(), "stream: STOPPED") {
		t.Fatalf("exit %d:\n%s", code, s.text())
	}
	// Hooks keep returning promptly with no stream.
	hook("UserPromptSubmit", "next", "")
}

// SS-005: SIGTERM ends the status screen and restores the terminal during
// capture, after an error, and after [s] kept a stopped result on screen.
func TestE2EStatusScreenExitsOnSIGTERM(t *testing.T) {
	e := newE2E(t)
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 drives the pseudo-terminal")
	}
	transcript := filepath.Join(t.TempDir(), claudeSession+".jsonl")
	if err := os.WriteFile(transcript, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	attach := []string{e.bin, "claude:" + claudeSession, "--server", e.server, "--transcript", transcript}
	for _, tc := range []struct {
		name string
		spec []string
		cmd  []string
	}{
		{"after an error", []string{"ERROR / INCOMPLETE"}, []string{e.bin, "claude:no-such-session", "--server", e.server}},
		{"during capture", []string{"WAITING FOR NEXT TURN"}, attach},
		{"after [s] stop", []string{"WAITING FOR NEXT TURN", "s", "STOPPED"}, attach},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append(append([]string{filepath.Join(e.root, "scripts/pty_signal.py")}, tc.spec...), "--")
			cmd := exec.CommandContext(t.Context(), py, append(args, tc.cmd...)...)
			cmd.Env = e.env
			if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "PASS") {
				t.Fatalf("%v: %s", err, out)
			}
		})
	}
}

// slowProxy puts a delay in front of every record upload to the server.
func (e *e2e) slowProxy(delay time.Duration) string {
	e.t.Helper()
	target, err := url.Parse(strings.TrimSuffix(e.server, "/acp"))
	if err != nil {
		e.t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(target)
	rp.FlushInterval = -1 // SSE streams pass through
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(b))
			if bytes.Contains(b, []byte(`"session/update"`)) {
				time.Sleep(delay)
			}
		}
		r.Host = target.Host // the loopback debug server checks Host
		rp.ServeHTTP(w, r)
	}))
	e.t.Cleanup(hs.Close)
	return hs.URL + "/acp"
}

// SS-001: when the Codex thread closes by itself, the records still queued
// behind a slow server are delivered before the stream ends cleanly.
func TestE2ECodexSourceClosedDeliversQueuedRecords(t *testing.T) {
	e := newE2E(t)
	e.codexDaemon("codex-midturn.jsonl", `{"method":"thread/closed","params":{"threadId":"`+codexThread+`"}}`)
	e.server = e.slowProxy(60 * time.Millisecond)
	s := e.start("codex:" + codexThread)
	remote := s.remoteID(t)
	if code := s.exit(t); code != 0 || !strings.Contains(s.text(), "the observed session ended") || !strings.Contains(s.text(), "STOPPED") {
		t.Fatalf("exit %d:\n%s", code, s.text())
	}
	if !regexp.MustCompile(`forwarded (\d{2,}) record\(s\), .*; 0 failed`).MatchString(s.text()) {
		t.Fatalf("not all records were sent:\n%s", s.text())
	}
	got := e.transcript(remote, func(s sample) bool { return len(s.Messages) >= 2 })
	if u := users(got); len(u) == 0 || !strings.HasPrefix(u[0], "NEXT-TURN-MARKER") || got.Messages[1].Content != "next" {
		t.Fatalf("final turn not delivered: %+v", got.Messages)
	}
}
