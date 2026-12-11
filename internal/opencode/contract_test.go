//go:build agentcontract

package opencode

// Contract test against the real opencode on PATH, OpenCode 1 or 2
// (mise run test:agents): where it keeps its database, and whether the
// session `opencode run` creates is the one the stream command takes for
// the new session (Expect, then Follow), and what Locate, Latest (what
// --continue resumes), List, `session list` and the export say of it.
//
// TestContractSubagent checks, with a scripted model that makes the root
// call OpenCode's task tool once, what the follower's subagent discovery
// relies on: the running call names its subagent, and the subagent's
// export names the root as its parent.
//
// It needs no login and calls no real model: OpenCode runs in a temporary
// home (HOME and the XDG folders), with every provider but one disabled, a
// provider of the test's own (whose server answers every request 401, or,
// for TestContractSubagent, with scripted answers), and with the API key
// variables removed. OpenCode 2 runs --standalone, so it never starts or
// uses a background service.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

// contractPrompt is the one-line prompt; the session's user message.
const contractPrompt = "reply with just OK"

// followTimeout bounds Follow's end: the database settling, a last export
// and the session's end.
const followTimeout = time.Minute

func TestContractSession(t *testing.T) {
	// OpenCode's own commands (sessions, export, FindDatabase) run with this
	// process's environment, so each case sets it: no case runs in
	// parallel.
	isolate(t, agentcontract.Home(t), "")
	version := agentcontract.Require(t, "opencode")
	bin, err := exec.LookPath("opencode")
	if err == nil {
		bin, err = filepath.Abs(bin)
	}
	if err != nil {
		t.Fatal(err)
	}
	server := noModel(t)
	r := contractRun{version: version, bin: bin, modelServer: server.URL}
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) { r.check(t, c, "") })
	}
	// OPENCODE_DB moves the database: a name relative to the data folder.
	t.Run("OPENCODE_DB", func(t *testing.T) { r.check(t, agentcontract.Checkouts(t)[0], "contract.db") })
	if n := server.requests.Load(); n > 0 {
		t.Logf("the test's model server refused %d requests", n)
	}
}

// contractRun is the opencode on PATH and the test's model server.
type contractRun struct {
	version, bin, modelServer string
}

// check runs opencode once in checkout c, in a temporary home (with
// OPENCODE_DB set to db, unless ""), and checks what the package finds of
// the session it creates.
func (r contractRun) check(t *testing.T, c agentcontract.Checkout, db string) {
	version, bin := r.version, r.bin
	home := agentcontract.Home(t)
	dataHome := isolate(t, home, r.modelServer)
	if db != "" {
		t.Setenv(dbEnv, db)
	}
	reports := &reportLog{}
	ctx := t.Context()
	var err error

	// As the stream command (openCodeConfig): the version picks the
	// commands, the data folder is XDG_DATA_HOME's, then the database is
	// found.
	cfg := Config{Repo: c.Repo, Bin: bin, Version: DetectVersion(ctx, bin), DataDir: filepath.Join(dataHome, "opencode"), Report: reports.add, FinalFlush: time.Second}
	if cfg.Version.Guessed {
		t.Fatalf("%s: DetectVersion could not read the version", version)
	}
	if cfg.Database, err = FindDatabase(ctx, cfg); err != nil {
		t.Fatalf("%s: FindDatabase: %v", version, err)
	}
	inside(t, version, "FindDatabase (before the run)", cfg.Database, dataHome)
	if want := filepath.Join(cfg.DataDir, db); db != "" && cfg.Database != want {
		t.Fatalf("%s: with %s=%s, FindDatabase = %s, want %s", version, dbEnv, db, cfg.Database, want)
	}
	t.Logf("%s (V1 %v): database %s", version, cfg.Version.V1, cfg.Database)

	s, err := Expect(ctx, cfg, c.Dir)
	if err != nil {
		t.Fatalf("%s: Expect(%s): %v", version, c.Dir, err)
	}
	st := &fakeStarter{}
	end, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- Follow(ctx, cfg, s, st, end) }()

	args := []string{"run", contractPrompt}
	if !cfg.Version.V1 {
		args = []string{"run", "--standalone", contractPrompt}
	}
	agentcontract.Run(t, c, os.Environ(), "opencode", args...)
	close(end)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: Follow: %v\nreports:\n%s", version, err, reports)
		}
	case <-time.After(followTimeout):
		t.Fatalf("%s: Follow did not end within %v\nreports:\n%s", version, followTimeout, reports)
	}

	// What opencode lists: one session, which ran in the launch
	// folder.
	all, err := sessions(ctx, cfg)
	if err != nil {
		t.Fatalf("%s: session list: %v", version, err)
	}
	if len(all) != 1 {
		t.Fatalf("%s: opencode lists %v, want one session", version, all)
	}
	id := all[0].ID
	if all[0].Directory != c.Dir {
		t.Errorf("%s: session %s ran in %s, want the launch folder %s", version, id, all[0].Directory, c.Dir)
	}
	// The new session Follow took: it.
	if got := st.started(); !slices.Equal(got, []string{id}) {
		t.Errorf("%s: Follow (after Expect in %s) streamed %v, want [%s]\nreports:\n%s", version, c.Dir, got, id, reports)
	}

	// Once OpenCode 1's database is there, it is asked too: the same
	// file.
	switch after, err := FindDatabase(ctx, cfg); {
	case err != nil:
		t.Errorf("%s: FindDatabase (after the run): %v", version, err)
	case after != cfg.Database:
		t.Errorf("%s: FindDatabase = %s after the run, %s before", version, after, cfg.Database)
	case !agentcontract.Exists(after):
		t.Errorf("%s: no database at %s, which FindDatabase names; the data folder has %v", version, after, keys(agentcontract.Snapshot(t, cfg.DataDir)))
	}

	if l, err := Locate(ctx, cfg, id); err != nil {
		t.Errorf("%s: Locate(%s): %v", version, id, err)
	} else if l.Dir != c.Dir {
		t.Errorf("%s: Locate(%s) ran in %s, want %s", version, id, l.Dir, c.Dir)
	}
	if l, err := Latest(ctx, cfg, c.Dir); err != nil {
		t.Errorf("%s: Latest(%s): %v", version, c.Dir, err)
	} else if l.ID != id || l.Dir != c.Dir {
		t.Errorf("%s: Latest(%s) = %s in %s, want %s", version, c.Dir, l.ID, l.Dir, id)
	}
	listed, err := List(c.Repo)
	if err != nil {
		t.Fatalf("%s: List: %v", version, err)
	}
	if !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == id && !l.ExportFailed }) {
		t.Errorf("%s: List doesn't have %s, exported: %v", version, id, listed)
	}

	// The export reads as the CLI's OpenCode transcript, and the
	// session's log (what is streamed) has the prompt as the user's.
	out, err := export(ctx, cfg, id)
	if err != nil {
		t.Fatalf("%s: export %s: %v", version, id, err)
	}
	if n := userMessages(t, out); n != 1 {
		t.Errorf("%s: export %s has %d user messages with the prompt, want 1", version, id, n)
	}
	f, err := openLogRead(c.Repo, place{id: id})
	if err != nil {
		t.Fatalf("%s: %v", version, err)
	}
	log, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}
	if n := userMessages(t, LogExport(log)); n != 1 {
		t.Errorf("%s: session log of %s has %d user messages with the prompt, want 1\nreports:\n%s", version, id, n, reports)
	}
	t.Logf("session %s in %s; Follow reported:\n%s", id, c.Dir, reports)
}

// isolate sets this process's environment (for the test) to OpenCode in a
// temporary home: HOME, XDG_DATA_HOME, XDG_CONFIG_HOME, XDG_STATE_HOME,
// XDG_CACHE_HOME and XDG_RUNTIME_DIR in home; no OPENCODE_ variable but
// those switching off updates, downloads and other agents' settings; no
// API key, token or cloud credentials. With a model server, OpenCode's
// configuration enables only a provider of its own, served there. It
// returns XDG_DATA_HOME.
func isolate(t *testing.T, home, modelServer string) string {
	t.Helper()
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(name)
		if strings.HasPrefix(upper, "OPENCODE_") || strings.Contains(upper, "API_KEY") || strings.Contains(upper, "TOKEN") ||
			strings.Contains(upper, "SECRET") || strings.Contains(upper, "CREDENTIALS") ||
			strings.HasPrefix(upper, "AWS_") || strings.HasPrefix(upper, "AZURE_") || strings.HasPrefix(upper, "GOOGLE_") || strings.HasPrefix(upper, "VERTEX") {
			t.Setenv(name, "") // restored after the test
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	dir := func(name string) string {
		d := filepath.Join(home, name)
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		return d
	}
	data, config := dir("data"), dir("config")
	for name, value := range map[string]string{
		"HOME": dir("home"), "XDG_DATA_HOME": data, "XDG_CONFIG_HOME": config,
		"XDG_STATE_HOME": dir("state"), "XDG_CACHE_HOME": dir("cache"), "XDG_RUNTIME_DIR": dir("run"),
		"OPENCODE_DISABLE_AUTOUPDATE": "1", "OPENCODE_DISABLE_MODELS_FETCH": "1", "OPENCODE_DISABLE_LSP_DOWNLOAD": "1",
		"OPENCODE_DISABLE_DEFAULT_PLUGINS": "1", "OPENCODE_DISABLE_CLAUDE_CODE": "1",
	} {
		t.Setenv(name, value)
	}
	if modelServer != "" {
		conf := `{"autoupdate": false, "share": "disabled", "enabled_providers": ["contract"], "model": "contract/none", "small_model": "contract/none",
  "provider": {"contract": {"npm": "@ai-sdk/openai-compatible", "name": "contract test",
    "options": {"baseURL": "` + modelServer + `/v1", "apiKey": "none"}, "models": {"none": {"name": "none", "tool_call": true}}}}}`
		if err := os.WriteFile(filepath.Join(dir(filepath.Join("config", "opencode")), "opencode.json"), []byte(conf), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return data
}

// modelServer is the test's model provider: every request is refused 401
// (which OpenCode doesn't retry), after the session is written.
type modelServer struct {
	*httptest.Server

	requests atomic.Int64
}

func noModel(t *testing.T) *modelServer {
	t.Helper()
	m := &modelServer{}
	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body) //nolint:errcheck // a request refused either way
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"contract test: no model","type":"invalid_request_error","code":"invalid_api_key"}}`)) //nolint:errcheck // a client gone is no matter
	}))
	t.Cleanup(m.Close)
	return m
}

// subagentMarker is the prompt the scripted task call gives its subagent:
// a request with it in a user message, and no tool result yet, is the
// subagent's first turn.
const subagentMarker = "SUBAGENT-PROMPT-7f3"

// taskModel is a provider that makes OpenCode run one subagent.
//   - The root's first turn (task or subagent among its tools, no tool
//     result yet) gets one call of that tool.
//   - The subagent's first turn runs onHeld (once) before it is answered,
//     while the root's call is running.
//   - Every other request (later turns, titles) is answered with text.
//
// It answers in the chat completions stream format.
type taskModel struct {
	*httptest.Server

	onHeld  func()
	once    sync.Once
	offered atomic.Bool // a request offered the task or subagent tool
}

func newTaskModel(t *testing.T, onHeld func()) *taskModel {
	t.Helper()
	m := &taskModel{onHeld: onHeld}
	m.Server = httptest.NewServer(http.HandlerFunc(m.serve))
	t.Cleanup(m.Close)
	return m
}

// chatRequest is what taskModel reads of a chat completions request.
type chatRequest struct {
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"` // a string or parts: searched as text
	} `json:"messages"`
	Tools []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	} `json:"tools"`
}

func (m *taskModel) serve(w http.ResponseWriter, r *http.Request) {
	var req chatRequest
	_ = json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req) //nolint:errcheck // a request not read is answered with text
	tools, user, answered := map[string]bool{}, "", false
	for _, tl := range req.Tools {
		tools[tl.Function.Name] = true
	}
	if tools["task"] || tools["subagent"] {
		m.offered.Store(true)
	}
	for _, msg := range req.Messages {
		switch msg.Role {
		case "user":
			user += string(msg.Content)
		case "tool":
			answered = true
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	switch {
	case !answered && strings.Contains(user, subagentMarker):
		m.once.Do(m.onHeld)
		writeSSE(w, `{"role":"assistant","content":"subagent done"}`, "stop")
	case !answered && (tools["task"] || tools["subagent"]):
		name, kind := "task", "subagent_type" // OpenCode 1
		if !tools["task"] {
			name, kind = "subagent", "agent" // OpenCode 2
		}
		args, _ := json.Marshal(map[string]string{kind: "general", "description": "contract child", "prompt": subagentMarker}) //nolint:errcheck,errchkjson // strings
		fn := map[string]string{"name": name, "arguments": string(args)}
		calls := []map[string]any{{"index": 0, "id": "call_1", "type": "function", "function": fn}}
		delta, _ := json.Marshal(map[string]any{"role": "assistant", "tool_calls": calls}) //nolint:errcheck,errchkjson // plain values
		writeSSE(w, string(delta), "tool_calls")
	default:
		writeSSE(w, `{"role":"assistant","content":"done"}`, "stop")
	}
}

// writeSSE writes a completion stream: one delta, its finish, [DONE].
func writeSSE(w io.Writer, delta, finish string) {
	for _, data := range []string{
		`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"none","choices":[{"index":0,"delta":` + delta + `}]}`,
		`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"none","choices":[{"index":0,"delta":{},"finish_reason":"` + finish + `"}],` +
			`"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
		`[DONE]`,
	} {
		_, _ = io.WriteString(w, "data: "+data+"\n\n") //nolint:errcheck // a client gone is no matter
	}
}

// inside fails the test unless path is inside folder.
func inside(t *testing.T, version, what, path, folder string) {
	t.Helper()
	if rel, err := filepath.Rel(folder, path); err != nil || !filepath.IsLocal(rel) {
		t.Fatalf("%s: %s = %s, want a file inside the test's data home %s", version, what, path, folder)
	}
}

// userMessages counts the user messages of an export (either version's)
// holding the prompt, as the CLI's OpenCode adapter reads them.
func userMessages(t *testing.T, export []byte) int {
	t.Helper()
	lines, err := transcript.OpenCodeSnapshotLines(export)
	if err != nil {
		t.Fatalf("the export doesn't read as OpenCode's: %v", err)
	}
	a := newAdapter()
	role, content := map[string]string{}, map[string][]byte{}
	for _, line := range lines {
		for _, r := range a.Feed(append(line, '\n')) {
			if r.Role != "" {
				role[r.ID] = r.Role
			}
			content[r.ID] = append(content[r.ID], r.Content...)
		}
	}
	n := 0
	for id, r := range role {
		if r == "user" && bytes.Contains(content[id], []byte(contractPrompt)) {
			n++
		}
	}
	return n
}

func keys(m map[string]bool) []string {
	var k []string
	for f := range m {
		k = append(k, f)
	}
	slices.Sort(k)
	return k
}

// reportLog keeps Config.Report's lines, for failure messages.
type reportLog struct {
	mu    sync.Mutex
	lines []string
}

func (r *reportLog) add(line string) {
	r.mu.Lock()
	r.lines = append(r.lines, line)
	r.mu.Unlock()
}

func (r *reportLog) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.lines, "\n")
}

// A task call names its subagent while it runs, and the subagent's export
// names the root as its parent; once done, the CLI's adapter links the
// call to it. OpenCode 2 runs a subagent in the background: its call is
// done at once, and the subagent's own export stays unfinished while it
// runs, which keeps the follower exporting it. That is what the follower's discovery relies on, in the
// installed OpenCode's version.
func TestContractSubagent(t *testing.T) {
	tctx := t.Context() // cancelled before the cleanups restore the environment
	// held is what onHeld found while the subagent ran: sent once, from the
	// model's handler; received after the run (the channel orders it).
	type found struct {
		root, parent string
		calls        []launch
		unfinished   bool // the subagent's own export
		err          error
	}
	held := make(chan found, 1)
	var cfg Config // set before the run, read by onHeld during it
	var cfgMu sync.Mutex
	model := newTaskModel(t, func() {
		cfgMu.Lock()
		cfg := cfg
		cfgMu.Unlock()
		ctx, cancel := context.WithTimeout(tctx, time.Minute)
		defer cancel()
		var f found
		f.root, f.calls, f.err = rootLaunches(ctx, cfg)
		if f.err == nil && len(f.calls) == 1 {
			var data []byte
			if data, f.err = export(ctx, cfg, f.calls[0].child); f.err == nil {
				var lines [][]byte
				if f.parent, f.err = exportParent(data); f.err == nil {
					if lines, f.err = transcript.OpenCodeSnapshotLines(data); f.err == nil {
						f.unfinished = unfinished(lines)
					}
				}
			}
		}
		held <- f
	})
	// Isolated before anything runs opencode, Require's --version too.
	dataHome := isolate(t, agentcontract.Home(t), model.URL)
	version := agentcontract.Require(t, "opencode")
	bin, err := exec.LookPath("opencode")
	if err == nil {
		bin, err = filepath.Abs(bin)
	}
	if err != nil {
		t.Fatal(err)
	}
	c := agentcontract.Checkouts(t)[0]
	ctx := t.Context()
	// As contractRun.check (and the stream command) builds it.
	runCfg := Config{Repo: c.Repo, Bin: bin, Version: DetectVersion(ctx, bin), DataDir: filepath.Join(dataHome, "opencode"), Report: (&reportLog{}).add, FinalFlush: time.Second}
	if runCfg.Version.Guessed {
		t.Fatalf("%s: DetectVersion could not read the version", version)
	}
	if runCfg.Database, err = FindDatabase(ctx, runCfg); err != nil {
		t.Fatalf("%s: FindDatabase: %v", version, err)
	}
	inside(t, version, "FindDatabase", runCfg.Database, dataHome)
	t.Logf("%s (V1 %v)", version, runCfg.Version.V1)
	cfgMu.Lock()
	cfg = runCfg
	cfgMu.Unlock()

	args := []string{"run", "start"}
	if !runCfg.Version.V1 {
		args = []string{"run", "--standalone", "start"}
	}
	agentcontract.Run(t, c, os.Environ(), "opencode", args...)
	var mid found
	select {
	case mid = <-held:
	default:
		if !model.offered.Load() {
			t.Skipf("%s offers no task or subagent tool", version)
		}
		t.Fatalf("%s offered the subagent tool but its subagent never asked the model, or the run ended while the checks ran", version)
	}
	if mid.err != nil || len(mid.calls) != 1 {
		t.Fatalf("%s: while the subagent ran: %d task calls, %v", version, len(mid.calls), mid.err)
	}
	call := mid.calls[0]
	// Running, or done at once while the subagent runs in the background.
	if !call.running() && !mid.unfinished || !ValidID(call.child) || mid.parent != mid.root {
		t.Errorf("%s: while the subagent ran: call %+v, its export unfinished %v, its parent %q; want the call running or the subagent's export unfinished, an OpenCode ID, %q",
			version, call, mid.unfinished, mid.parent, mid.root)
	}
	if !call.running() {
		t.Logf("%s: the subagent runs in the background (its call is %s)", version, call.status)
	}
	final, err := export(ctx, runCfg, mid.root)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := transcript.OpenCodeSnapshotLines(final)
	if err != nil {
		t.Fatal(err)
	}
	if got := launches(lines); len(got) != 1 || got[0].child != call.child || got[0].running() {
		t.Errorf("%s: after the run: launches %+v, want %s's completed", version, got, call.child)
	}
	// The CLI's adapter, fed the lines as userMessages feeds them, links
	// the call to the subagent: the result of the tool_use block in a
	// record's Content.
	type block struct {
		Type   string                 `json:"type"`
		ID     string                 `json:"id"`
		Result *transcript.ToolResult `json:"result"`
	}
	a := newAdapter()
	linked := map[string]bool{}
	for _, line := range lines {
		for _, r := range a.Feed(append(line, '\n')) {
			var blocks []block
			if json.Unmarshal(r.Content, &blocks) != nil {
				continue
			}
			for _, b := range blocks {
				if b.Result != nil && b.Result.Agent != nil && b.Result.Agent.ID == call.child {
					linked[b.ID] = true
				}
			}
		}
	}
	if len(linked) != 1 {
		t.Errorf("%s: after the run, the adapter links %d tool blocks (%v) to the subagent %s, want 1", version, len(linked), keys(linked), call.child)
	}
	t.Logf("%s: root %s ran the subagent %s", version, mid.root, call.child)
}

// rootLaunches is the listed session whose export names no parent, and the
// task calls of its export.
func rootLaunches(ctx context.Context, cfg Config) (string, []launch, error) {
	listed, err := sessions(ctx, cfg)
	if err != nil {
		return "", nil, err
	}
	for _, l := range listed {
		data, err := export(ctx, cfg, l.ID)
		if err != nil {
			return "", nil, err
		}
		if p, err := exportParent(data); err != nil {
			return "", nil, err
		} else if p != "" {
			continue
		}
		lines, err := transcript.OpenCodeSnapshotLines(data)
		if err != nil {
			return "", nil, err
		}
		return l.ID, launches(lines), nil
	}
	return "", nil, errors.New("no root session listed")
}
