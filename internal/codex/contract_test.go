//go:build agentcontract

package codex

// Contract test against the real codex on PATH (mise run test:agents):
// where codex saves a session's rollout, and what its session_meta says,
// compared with where LocateRollout and List look. It needs no login:
// codex runs with a made-up API key against a local provider that refuses
// every request (codex 0.176 stops before saving anything without a
// login), and saves the rollout, prompt included, before the request fails.
// It runs codex exec, which the stream command refuses (it isn't
// interactive) but which saves its rollout where an interactive codex
// does; what the terminal TUI's session_meta says (its originator and
// source, which Expect checks) isn't covered.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

// rolloutPlace is a rollout's path below Codex's home: a day folder, and a
// name with its start time and session ID.
var rolloutPlace = regexp.MustCompile(`^sessions/\d{4}/\d{2}/\d{2}/rollout-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-([0-9a-f-]{36})\.jsonl$`)

// deadProxy refuses every connection: codex's proxy, so it reaches only
// the test's own server (NO_PROXY).
const deadProxy = "http://127.0.0.1:9"

// codexEnv is codex's environment for a contract run, with set applied as
// agentcontract.Env does: no login (OpenAI's key removed, Codex's made up),
// a plain shell (the rollouts name it), and no way out but the test's own
// server on 127.0.0.1.
func codexEnv(set ...string) []string {
	base := []string{"OPENAI_API_KEY", "CODEX_API_KEY=contract-test-not-a-key", "SHELL=/bin/sh",
		"NO_PROXY=127.0.0.1,localhost", "no_proxy=127.0.0.1,localhost"}
	for _, name := range []string{"HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"} {
		base = append(base, name+"="+deadProxy, strings.ToLower(name)+"="+deadProxy)
	}
	return agentcontract.Env(append(base, set...)...)
}

func TestContractSessionPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "codex")
	var asked atomic.Int64
	refuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		http.Error(w, `{"error":{"message":"contract test"}}`, http.StatusUnauthorized)
	}))
	t.Cleanup(refuse.Close)
	// After the subtests: codex asked the refusing provider, no other one.
	t.Cleanup(func() {
		if asked.Load() == 0 && !t.Failed() {
			t.Errorf("%s: codex never asked the test's provider", version)
		}
	})
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			home := agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, CodexHome: home}
			// No real login: Codex's home is the test's, its provider the
			// refusing server, its key made up, and OpenAI's key removed.
			config := "model_provider = \"contract\"\n\n[model_providers.contract]\n" +
				"name = \"contract\"\nbase_url = \"" + refuse.URL + "/v1\"\n" +
				"env_key = \"CODEX_API_KEY\"\nwire_api = \"responses\"\n"
			if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0o600); err != nil {
				t.Fatal(err)
			}
			env := codexEnv("CODEX_HOME=" + home)

			// Only its sessions: Codex unpacks its plugins in its home too.
			sessions := filepath.Join(home, "sessions")
			before := agentcontract.Snapshot(t, sessions)
			agentcontract.Run(t, c, env, "codex", "exec", "reply with just OK")
			got := agentcontract.Added(sessions, before, agentcontract.Snapshot(t, sessions), ".jsonl")
			if len(got) != 1 {
				t.Fatalf("%s: codex saved %v, want one rollout", version, got)
			}
			rel, err := filepath.Rel(home, got[0])
			if err != nil {
				t.Fatal(err)
			}
			m := rolloutPlace.FindStringSubmatch(filepath.ToSlash(rel))
			if m == nil || !ValidID(m[1]) {
				t.Fatalf("%s: rollout at %s, want sessions/YYYY/MM/DD/rollout-<time>-<id>.jsonl", version, rel)
			}
			id := m[1]

			r, err := LocateRollout(cfg, id)
			switch {
			case err != nil:
				t.Fatalf("%s: LocateRollout(%s): %v", version, id, err)
			case r.Path != got[0]:
				t.Errorf("%s: LocateRollout(%s) = %s, want %s", version, id, r.Path, got[0])
			case r.CWD != c.Dir:
				t.Errorf("%s: %s: session_meta cwd %s, want %s", version, rel, r.CWD, c.Dir)
			}
			listed, err := List(t.Context(), cfg)
			if err != nil {
				t.Fatalf("%s: List: %v", version, err)
			}
			if !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == id && l.Dir == c.Dir }) {
				t.Errorf("%s: List doesn't have %s in %s: %v", version, id, c.Dir, listed)
			}
		})
	}
}

// subagentMarker is in the task the scripted model gives the subagent: a
// request whose input holds it (other than in the parent's spawn call) is
// the subagent's.
const subagentMarker = "contract-subagent-marker"

// subagentModel is a scripted model speaking the Responses API (SSE): asked
// with a spawn tool on offer and no spawn output yet, it spawns one
// subagent; then it waits for it (if a wait tool is offered); then the
// parent says "parent done". The subagent says "child done".
type subagentModel struct {
	*httptest.Server

	// offered is set once a request offers the spawn tool.
	offered atomic.Bool
	// asked counts the requests.
	asked atomic.Int64
	// nested: the subagent spawns a subagent of its own (marked
	// nestedMarker) and waits for it before it says "child done".
	nested bool
}

// nestedMarker is in the task a nested subagent is given.
const nestedMarker = "contract-nested-marker"

func newSubagentModel(t *testing.T, nested bool) *subagentModel {
	t.Helper()
	m := &subagentModel{nested: nested}
	m.Server = httptest.NewServer(http.HandlerFunc(m.serve))
	t.Cleanup(m.Close)
	return m
}

// offeredTool is a function tool a request offers, and the namespace it is
// in ("" at the top level).
type offeredTool struct{ namespace, name string }

// requestTools lists the function tools a request offers: in its tools,
// and (Codex 0.172 on) in its input's additional_tools items, namespaces
// included.
func requestTools(tools []json.RawMessage, input []json.RawMessage) []offeredTool {
	var found []offeredTool
	var walk func(namespace string, tools []json.RawMessage)
	walk = func(namespace string, tools []json.RawMessage) {
		for _, raw := range tools {
			var tool struct {
				Type  string            `json:"type"`
				Name  string            `json:"name"`
				Tools []json.RawMessage `json:"tools"`
			}
			if json.Unmarshal(raw, &tool) != nil {
				continue
			}
			switch tool.Type {
			case "namespace":
				walk(tool.Name, tool.Tools)
			case "function":
				found = append(found, offeredTool{namespace, tool.Name})
			}
		}
	}
	walk("", tools)
	for _, raw := range input {
		var item struct {
			Type  string            `json:"type"`
			Tools []json.RawMessage `json:"tools"`
		}
		if json.Unmarshal(raw, &item) == nil && item.Type == "additional_tools" {
			walk("", item.Tools)
		}
	}
	return found
}

func (m *subagentModel) serve(w http.ResponseWriter, r *http.Request) {
	n := m.asked.Add(1)
	if r.URL.Path != "/v1/responses" {
		http.NotFound(w, r)
		return
	}
	var req struct {
		Tools []json.RawMessage `json:"tools"`
		Input []json.RawMessage `json:"input"`
	}
	body, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(body, &req)
	}
	if err != nil {
		http.Error(w, `{"error":{"message":"contract test: unreadable request"}}`, http.StatusBadRequest)
		return
	}
	tools := requestTools(req.Tools, req.Input)
	tool := func(name string) (offeredTool, bool) {
		i := slices.IndexFunc(tools, func(t offeredTool) bool { return t.name == name })
		if i < 0 {
			return offeredTool{}, false
		}
		return tools[i], true
	}
	// Only the messages' text: the parent's own spawn call (a
	// function_call) names the marker too.
	child, grandchild, outputs := false, false, map[string]bool{}
	for _, raw := range req.Input {
		var item struct {
			Type   string `json:"type"`
			CallID string `json:"call_id"`
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		if item.Type == "function_call_output" {
			outputs[item.CallID] = true
		} else if item.Type != "function_call" {
			child = child || bytes.Contains(raw, []byte(subagentMarker))
			grandchild = grandchild || bytes.Contains(raw, []byte(nestedMarker))
		}
	}
	spawn, canSpawn := tool("spawn_agent")
	wait, canWait := tool("wait_agent")
	if canSpawn {
		m.offered.Store(true)
	}
	var out outputItem
	switch {
	case grandchild:
		out = assistantMessage("grandchild done")
	case child && m.nested && canSpawn && !outputs["call_spawn_nested"]:
		out = functionCall(spawn, "call_spawn_nested", spawnArgs{"contract_grandchild", "Reply " + nestedMarker, "none"})
	case child && m.nested && canSpawn && canWait && !outputs["call_wait_nested"]:
		out = functionCall(wait, "call_wait_nested", map[string]any{"timeout_ms": 60000})
	case child:
		out = assistantMessage("child done")
	case canSpawn && !outputs["call_spawn"]:
		out = functionCall(spawn, "call_spawn", spawnArgs{"contract_child", "Reply " + subagentMarker, "none"})
	case canSpawn && canWait && !outputs["call_wait"]:
		out = functionCall(wait, "call_wait", map[string]any{"timeout_ms": 60000})
	default:
		out = assistantMessage("parent done")
	}
	item, err := json.Marshal(out)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	id := fmt.Sprintf("resp_%d", n)
	w.Header().Set("Content-Type", "text/event-stream")
	for _, ev := range []struct{ name, data string }{
		{"response.created", `{"type":"response.created","response":{"id":"` + id + `"}}`},
		{"response.output_item.done", `{"type":"response.output_item.done","item":` + string(item) + `}`},
		{"response.completed", `{"type":"response.completed","response":{"id":"` + id + `","usage":` +
			`{"input_tokens":10,"input_tokens_details":{"cached_tokens":0},"output_tokens":5,` +
			`"output_tokens_details":{"reasoning_tokens":0},"total_tokens":15}}}`},
	} {
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.name, ev.data)
	}
}

// spawnArgs are spawn_agent's arguments: fork_turns "none" gives the
// subagent only its task.
type spawnArgs struct {
	TaskName  string `json:"task_name"`
	Message   string `json:"message"`
	ForkTurns string `json:"fork_turns"`
}

// outputItem is a response's output item: an assistant message or a
// function call.
type outputItem struct {
	Type      string        `json:"type"`
	Role      string        `json:"role,omitempty"`
	ID        string        `json:"id,omitempty"`
	Content   []outputBlock `json:"content,omitempty"`
	Name      string        `json:"name,omitempty"`
	Namespace string        `json:"namespace,omitempty"`
	Arguments string        `json:"arguments,omitempty"`
	CallID    string        `json:"call_id,omitempty"`
}

type outputBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func assistantMessage(text string) outputItem {
	return outputItem{Type: "message", Role: "assistant", ID: "msg_contract", Content: []outputBlock{{Type: "output_text", Text: text}}}
}

func functionCall(tool offeredTool, callID string, args any) outputItem {
	a, err := json.Marshal(args)
	if err != nil {
		panic(err)
	}
	return outputItem{Type: "function_call", Name: tool.name, Namespace: tool.namespace, Arguments: string(a), CallID: callID}
}

// subagentRollout is a rollout a subagent run saved.
type subagentRollout struct {
	path, id string
	meta     rolloutMeta
	data     []byte
}

// parentID is the thread that spawned the rollout's, as its session_meta
// names it at source.subagent.thread_spawn.parent_thread_id ("" for a
// user's session).
func (r subagentRollout) parentID() string {
	var source struct {
		Subagent struct {
			ThreadSpawn struct {
				ParentThreadID string `json:"parent_thread_id"`
			} `json:"thread_spawn"`
		} `json:"subagent"`
	}
	if json.Unmarshal(r.meta.Source, &source) != nil {
		return ""
	}
	return source.Subagent.ThreadSpawn.ParentThreadID
}

// spawned is what the follower's own parser (spawnOf) reads from
// r's lines: the threads they spawn, in order.
func (r subagentRollout) spawned() []string {
	var out []string
	for line := range bytes.SplitSeq(r.data, []byte("\n")) {
		if s, ok := spawnOf(line); ok {
			out = append(out, s.thread)
		}
	}
	return out
}

// checkFollowed checks the follower finds subagent child of launcher in
// Codex's home as it would: launcher's rollout spawns child (by the
// follower's own parser; alone unless others may be named), child's
// session_meta names launcher as its parent, and locateChild finds and
// verifies child's rollout.
func checkFollowed(t *testing.T, version, home string, launcher, child subagentRollout, alone bool) {
	t.Helper()
	got := launcher.spawned()
	if alone && !slices.Equal(got, []string{child.id}) || !slices.Contains(got, child.id) {
		t.Errorf("%s: spawnedThreads over %s's rollout: %v, want [%s]", version, launcher.id, got, child.id)
	}
	if got := child.meta.parent(); got != launcher.id {
		t.Errorf("%s: %s's rolloutMeta.parent() = %q, want %s", version, child.id, got, launcher.id)
	}
	if r, err := locateChild(Config{CodexHome: home}, child.id, time.Time{}, launcher.id); err != nil || r.Path != child.path {
		t.Errorf("%s: locateChild(%s, launcher %s) = %+v, %v; want %s", version, child.id, launcher.id, r, err, child.path)
	}
	// Diagnostic: the records naming child, CollabAgentToolCall
	// spawnAgent included (no Codex yet writes one; spawnedThreads reads
	// only SubAgentActivity).
	t.Logf("%s: %s's spawn records of %s: %v", version, launcher.id, child.id, launcher.spawnRecords(child.id))
}

// spawnRecords lists the item_completed records in r naming child as
// spawned: "SubAgentActivity started" and "CollabAgentToolCall
// spawnAgent".
func (r subagentRollout) spawnRecords(child string) []string {
	var records []string
	for line := range bytes.SplitSeq(r.data, []byte("\n")) {
		var l struct {
			Type    string `json:"type"`
			Payload struct {
				Type string `json:"type"`
				Item struct {
					Type              string   `json:"type"`
					Kind              string   `json:"kind"`
					AgentThreadID     string   `json:"agent_thread_id"`
					Tool              string   `json:"tool"`
					ReceiverThreadIDs []string `json:"receiver_thread_ids"`
				} `json:"item"`
			} `json:"payload"`
		}
		if json.Unmarshal(line, &l) != nil || l.Type != "event_msg" || l.Payload.Type != "item_completed" {
			continue
		}
		it := l.Payload.Item
		switch {
		case it.Type == "SubAgentActivity" && it.Kind == "started" && it.AgentThreadID == child:
			records = append(records, "SubAgentActivity started")
		case it.Type == "CollabAgentToolCall" && it.Tool == "spawnAgent" && len(it.ReceiverThreadIDs) > 0 && it.ReceiverThreadIDs[0] == child:
			records = append(records, "CollabAgentToolCall spawnAgent")
		}
	}
	return records
}

// lastEvent is the payload type of r's last line when it is an event_msg.
func (r subagentRollout) lastEvent() string {
	lines := bytes.Split(bytes.TrimSuffix(r.data, []byte("\n")), []byte("\n"))
	var l struct {
		Type    string `json:"type"`
		Payload struct {
			Type string `json:"type"`
		} `json:"payload"`
	}
	if json.Unmarshal(lines[len(lines)-1], &l) != nil || l.Type != "event_msg" {
		return ""
	}
	return l.Payload.Type
}

// runSubagents runs codex exec once with a scripted model that spawns a
// subagent (and, nested, the subagent one of its own), and returns the
// rollouts it saved, the parent's first, each checked to be in a day
// folder, named after its session_meta id, and complete JSON lines. It
// skips when Codex offers no spawn tool.
func runSubagents(t *testing.T, nested bool) (version string, c agentcontract.Checkout, userHome string, rollouts []subagentRollout) {
	t.Helper()
	model := newSubagentModel(t, nested)
	version = agentcontract.Require(t, "codex")
	// HOME too: Codex lists skills from ~/.agents.
	userHome = agentcontract.Home(t)
	home := filepath.Join(userHome, ".codex")
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	config := "model_provider = \"contract\"\n\n[model_providers.contract]\n" +
		"name = \"contract\"\nbase_url = \"" + model.URL + "/v1\"\n" +
		"env_key = \"CODEX_API_KEY\"\nwire_api = \"responses\"\n"
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	c = agentcontract.Plain(t)
	// TZ: the rollouts name the time zone; the fixture shouldn't name this machine's.
	env := codexEnv("HOME="+userHome, "CODEX_HOME="+home, "TZ=UTC")
	sessions := filepath.Join(home, "sessions")
	before := agentcontract.Snapshot(t, sessions)
	agentcontract.Run(t, c, env, "codex", "exec", "Spawn one subagent.")
	if !model.offered.Load() {
		if model.asked.Load() == 0 {
			t.Fatalf("%s: codex never asked the test's model", version)
		}
		t.Skipf("%s offers no subagent tool", version)
	}
	got := agentcontract.Added(sessions, before, agentcontract.Snapshot(t, sessions), ".jsonl")
	want := 2
	if nested {
		want = 3
	}
	if len(got) != want {
		t.Fatalf("%s: codex saved %v, want %d rollouts (the parent's and each subagent's)", version, got, want)
	}
	for _, path := range got {
		rel, err := filepath.Rel(home, path)
		if err != nil {
			t.Fatal(err)
		}
		m := rolloutPlace.FindStringSubmatch(filepath.ToSlash(rel))
		if m == nil || !ValidID(m[1]) {
			t.Fatalf("%s: rollout at %s, want sessions/YYYY/MM/DD/rollout-<time>-<id>.jsonl", version, rel)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		meta, err := readMeta(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("%s: %s: %v", version, rel, err)
		}
		if meta.ID != m[1] {
			t.Errorf("%s: %s: session_meta id %s, want the name's %s", version, rel, meta.ID, m[1])
		}
		// Every line is complete JSON.
		if !bytes.HasSuffix(data, []byte("\n")) {
			t.Errorf("%s: %s doesn't end in a newline", version, rel)
		}
		for i, line := range bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n")) {
			if !json.Valid(line) {
				t.Errorf("%s: %s: line %d isn't JSON", version, rel, i+1)
			}
		}
		r := subagentRollout{path: path, id: m[1], meta: meta, data: data}
		// Each turn complete: codex exec waited for its subagents.
		if last := r.lastEvent(); last != "task_complete" {
			t.Errorf("%s: %s ends with %q, want its turn's task_complete", version, rel, last)
		}
		if meta.subagent() {
			rollouts = append(rollouts, r)
		} else {
			rollouts = append([]subagentRollout{r}, rollouts...)
		}
	}
	if rollouts[0].meta.subagent() || slices.ContainsFunc(rollouts[1:], func(r subagentRollout) bool { return !r.meta.subagent() }) {
		t.Fatalf("%s: rollouts %v: want one user's and the rest subagents' (session_meta source)", version, got)
	}
	return version, c, userHome, rollouts
}

// TestContractSubagent runs codex exec once with a scripted model that
// spawns a subagent, and checks what the follower relies on: the
// subagent's own rollout in a day folder, its session_meta naming the
// parent, the parent's spawn record naming the subagent, and which of the
// CLI's converter paths each rollout takes. With ENTIRE_CONTRACT_CAPTURE
// set to a folder, it writes both rollouts there, sanitized, as
// parent.jsonl and child.jsonl (testdata/subagent's fixture).
func TestContractSubagent(t *testing.T) {
	t.Parallel()
	version, c, userHome, rollouts := runSubagents(t, false)
	parent, child := rollouts[0], rollouts[1]
	t.Logf("%s: parent %s (source %s, originator %s), subagent %s", version, parent.id, parent.meta.Source, parent.meta.Originator, child.id)

	// The subagent's source names its parent.
	if got := child.parentID(); got != parent.id {
		t.Errorf("%s: the subagent's session_meta source %s, want source.subagent.thread_spawn.parent_thread_id %s", version, child.meta.Source, parent.id)
	}
	// The follower finds the subagent from the parent's spawn record, as
	// it reads it.
	checkFollowed(t, version, filepath.Join(userHome, ".codex"), parent, child, true)
	// The parent's rollout takes the CLI's item path, the subagent's the
	// response_item path.
	if item, _ := transcript.CodexItemRolloutDecided(parent.data); !item {
		t.Errorf("%s: CodexItemRolloutDecided(parent) is not item", version)
	}
	if item, _ := transcript.CodexItemRolloutDecided(child.data); item {
		t.Errorf("%s: CodexItemRolloutDecided(subagent) is item, want the response_item path", version)
	}

	if dir := os.Getenv("ENTIRE_CONTRACT_CAPTURE"); dir != "" {
		// Both checked before either is written.
		private := privateStrings(t, c, userHome)
		files := map[string][]byte{}
		for name, r := range map[string]subagentRollout{"parent.jsonl": parent, "child.jsonl": child} {
			data, err := sanitizeRollout(r.data, map[string]string{c.Dir: "/repo", userHome: "/home"})
			if err != nil {
				t.Fatalf("sanitize %s: %v", name, err)
			}
			if err := checkSanitized(data, private); err != nil {
				t.Fatalf("not capturing %s: %v", name, err)
			}
			files[name] = data
		}
		for name, data := range files {
			if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("captured parent.jsonl and child.jsonl in %s", dir)
	}
}

// TestContractSubagentNested: a subagent spawns one of its own. Its
// rollout (on the response_item path) records the spawn as the parent's
// does, and the nested one's source names the subagent.
func TestContractSubagentNested(t *testing.T) {
	t.Parallel()
	version, _, userHome, rollouts := runSubagents(t, true)
	parent := rollouts[0]
	var child, grandchild subagentRollout
	for _, r := range rollouts[1:] {
		switch r.parentID() {
		case parent.id:
			child = r
		default:
			grandchild = r
		}
	}
	if child.id == "" || grandchild.parentID() != child.id {
		t.Fatalf("%s: sources %s and %s, want one naming the parent %s and the other naming it", version, rollouts[1].meta.Source, rollouts[2].meta.Source, parent.id)
	}
	// Both name the root as their session_id: LocateRollout's hint for a
	// subagent's ID names the root from it.
	for _, r := range []subagentRollout{child, grandchild} {
		if r.meta.SessionID != parent.id {
			t.Errorf("%s: subagent %s's session_id is %q, want the root %s", version, r.id, r.meta.SessionID, parent.id)
		}
	}
	home := filepath.Join(userHome, ".codex")
	checkFollowed(t, version, home, parent, child, false) // the grandchild may be named too (below)
	checkFollowed(t, version, home, child, grandchild, true)
	// The parent's rollout may name the grandchild too (fork_turns copies a
	// parent's lines): the follower then takes the launcher its rollout
	// names. Said, not required.
	if records := parent.spawnRecords(grandchild.id); len(records) > 0 {
		t.Logf("%s: the parent's rollout names the grandchild %s too: %v", version, grandchild.id, records)
	}
	if item, _ := transcript.CodexItemRolloutDecided(child.data); item {
		t.Errorf("%s: CodexItemRolloutDecided(subagent) is item, want the response_item path", version)
	}
}

// shellNamed is how a rollout names the user's shell: Codex takes the
// login shell from the user database, not SHELL.
var shellNamed = regexp.MustCompile(`<shell>[^<]*</shell>|"shell":"[^"]*"`)

// sanitizeRollout replaces each of paths' keys with its value, the shell
// named with sh, and the session_meta's payload.base_instructions.text
// with "<instructions>"; every other byte stays as Codex wrote it.
func sanitizeRollout(data []byte, paths map[string]string) ([]byte, error) {
	s := string(data)
	for from, to := range paths {
		s = strings.ReplaceAll(s, from, to)
	}
	s = shellNamed.ReplaceAllStringFunc(s, func(m string) string {
		if strings.HasPrefix(m, "<") {
			return "<shell>sh</shell>"
		}
		return `"shell":"sh"`
	})
	first, rest, _ := strings.Cut(s, "\n")
	var meta struct {
		Payload struct {
			BaseInstructions struct {
				Text *string `json:"text"`
			} `json:"base_instructions"`
		} `json:"payload"`
	}
	if err := json.Unmarshal([]byte(first), &meta); err != nil {
		return nil, err
	}
	if meta.Payload.BaseInstructions.Text == nil {
		return []byte(s), nil
	}
	// The text's encoding as it is in the line: the value of the one
	// "text" key after "base_instructions".
	at := strings.Index(first, `"base_instructions":`)
	if at < 0 {
		return nil, errors.New("no base_instructions key")
	}
	dec := json.NewDecoder(strings.NewReader(first[at+len(`"base_instructions":`):]))
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if tok != "text" {
			if d, ok := tok.(json.Delim); ok && d != '{' {
				return nil, errors.New("base_instructions has no text at its top")
			}
			continue
		}
		start := at + len(`"base_instructions":`) + int(dec.InputOffset())
		var text string
		if err := dec.Decode(&text); err != nil {
			return nil, err
		}
		end := at + len(`"base_instructions":`) + int(dec.InputOffset())
		value := strings.TrimLeft(first[start:end], ": \t")
		prefix := first[:end-len(value)]
		return []byte(prefix + `"<instructions>"` + first[end:] + "\n" + rest), nil
	}
}

// privateStrings are what a captured fixture must not hold: the run's
// checkout and home, this machine's home, temporary folder, user and host
// names, and the git remote of the checkout the test runs in.
func privateStrings(t *testing.T, c agentcontract.Checkout, userHome string) []string {
	t.Helper()
	private := []string{c.Dir, c.Repo, userHome, "/Users/", "/var/folders/", "/private/var/", "github.com", "git@"}
	if home, err := os.UserHomeDir(); err == nil {
		private = append(private, home)
	}
	if tmp, err := filepath.EvalSymlinks(os.TempDir()); err == nil {
		private = append(private, tmp, os.TempDir())
	}
	if u, err := user.Current(); err == nil {
		private = append(private, u.Username, u.Name)
	}
	if host, err := os.Hostname(); err == nil {
		short, _, _ := strings.Cut(host, ".")
		private = append(private, host, short)
	}
	if out, err := exec.CommandContext(t.Context(), "git", "remote", "-v").Output(); err == nil {
		for _, f := range strings.Fields(string(out)) {
			if strings.Contains(f, "/") || strings.Contains(f, ":") {
				private = append(private, f)
			}
		}
	}
	return slices.DeleteFunc(private, func(s string) bool { return len(s) < 3 })
}

// checkSanitized fails a fixture that still holds one of private, or
// names a shell other than sh.
func checkSanitized(data []byte, private []string) error {
	s := string(data)
	for _, p := range private {
		if strings.Contains(s, p) {
			return fmt.Errorf("it still holds %q", p)
		}
	}
	for _, m := range shellNamed.FindAllString(s, -1) {
		if m != "<shell>sh</shell>" && m != `"shell":"sh"` {
			return fmt.Errorf("it still names a shell: %s", m)
		}
	}
	return nil
}
