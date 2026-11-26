package agentguide

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ocHarness loads the plugin (argv[2]) the way OpenCode does, through both
// of its export's shapes: OpenCode 1 calls server({directory}) and its
// tool.execute.before(input, output) hook; OpenCode 2 calls setup(ctx),
// which registers ctx.tool.hook("execute.before"). Each step (argv[3],
// JSON) is one tool call; it prints, per step, what the hook threw (null
// when it didn't) and how long it took. It also calls setup with
// OpenCode 1's context (no ctx.tool), which must not throw.
const ocHarness = `const { default: plugin } = await import(process.argv[2]);
const steps = JSON.parse(process.argv[3]);
const out = { steps: [], setupWithoutTool: null, clientCalls: 0 };
try { await plugin.setup({}); } catch (e) { out.setupWithoutTool = String(e && e.message); }
for (const s of steps) {
  let hook, result;
  // A fake client whose sessions have the parents s.parents names, read
  // through either of the SDK's shapes.
  // Its first s.failFirst calls (counted over all steps) fail.
  const client = s.parents ? { session: { get: async (a) => { out.clientCalls++; if (out.clientCalls <= (s.failFirst || 0)) throw new Error("busy"); const id = a.path ? a.path.id : a.sessionID; return { data: { id, parentID: s.parents[id] } }; } } } : undefined;
  if (s.shape === "v1") {
    const hooks = await plugin.server({ directory: s.cwd, worktree: s.cwd, client });
    if (s.after) {
      const o = { title: "", output: "ran", metadata: {} };
      hook = async () => { await hooks["tool.execute.after"]({ tool: s.tool, sessionID: s.session, callID: "c", args: s.args }, o); result = o.output; };
    } else {
      hook = () => hooks["tool.execute.before"]({ tool: s.tool, sessionID: s.session, callID: "c" }, { args: s.args });
    }
  } else {
    const registered = {};
    await plugin.setup({ location: { directory: s.cwd }, client, tool: { hook: async (name, fn) => { registered[name] = fn; } } });
    if (s.after) {
      const e = { tool: s.tool, sessionID: s.session, agent: "build", id: "c", input: s.args, status: "completed", result: { output: "ran", content: [{ type: "text", text: "ran" }] } };
      hook = async () => { await registered["execute.after"](e); result = JSON.stringify(e.result.content); };
    } else {
      hook = () => registered["execute.before"]({ tool: s.tool, sessionID: s.session, agent: "build", id: "c", input: s.args });
    }
  }
  const start = Date.now();
  let threw = null;
  try { await hook(); } catch (e) { threw = String(e && e.message); }
  out.steps.push({ threw, ms: Date.now() - start, result: result ?? null });
}
console.log(JSON.stringify(out));
`

type ocStep struct {
	Shape   string         `json:"shape"` // v1 or v2
	After   bool           `json:"after"` // the hook after the tool ran
	Tool    string         `json:"tool"`
	Session string         `json:"session"`
	Args    map[string]any `json:"args"`
	Cwd     string         `json:"cwd"`
	// Parents is each session's parent, for the fake client, whose first
	// FailFirst calls (over all steps) fail.
	Parents   map[string]string `json:"parents,omitempty"`
	FailFirst int               `json:"failFirst,omitempty"`
}

type ocOutcome struct {
	Steps []struct {
		Threw  *string `json:"threw"`
		Ms     int     `json:"ms"`
		Result *string `json:"result"` // after: the tool's output as the model gets it
	} `json:"steps"`
	SetupWithoutTool *string `json:"setupWithoutTool"`
	ClientCalls      int     `json:"clientCalls"`
}

// runOpenCodePlugin runs steps through OpenCodePlugin in node, with a fake
// entire on PATH running script (none when script is ""); it returns what
// each step did and what entire got (its arguments, standard input and
// ENTIRE_STREAM_SELF, one line each per call).
func runOpenCodePlugin(t *testing.T, script string, steps ...ocStep) (ocOutcome, []string) {
	t.Helper()
	skipOnWindows(t, "the fake entire is a shell script")
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	write(t, dir, "plugin.mjs", OpenCodePlugin)
	write(t, dir, "harness.mjs", ocHarness)
	calls := filepath.Join(dir, "calls")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if script != "" {
		body := "#!/bin/sh\n{ printf '%s ' \"$@\"; echo; /bin/cat; echo; echo \"self=$ENTIRE_STREAM_SELF\"; } >> \"" + calls + "\"\n" + script + "\n"
		write(t, bin, "entire", body)
		if err := os.Chmod(filepath.Join(bin, "entire"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	steps = slices.Clone(steps) // parallel tests share theirs
	for i := range steps {
		if steps[i].Cwd == "" {
			steps[i].Cwd = dir
		}
	}
	js, err := json.Marshal(steps)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), node, filepath.Join(dir, "harness.mjs"), filepath.Join(dir, "plugin.mjs"), string(js))
	cmd.Env = append(os.Environ(), "PATH="+bin+":/bin:/usr/bin", "ENTIRE_STREAM_SELF=run:checkout")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("node: %v\n%s%s", err, out, stderr.String())
	}
	var got ocOutcome
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("harness printed %q: %v", out, err)
	}
	if got.SetupWithoutTool != nil {
		t.Errorf("setup threw with OpenCode 1's context: %s", *got.SetupWithoutTool)
	}
	data, err := os.ReadFile(calls)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var lines []string
	if len(data) > 0 {
		lines = strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	}
	return got, lines
}

// Values the tests share.
const (
	absA          = "/abs/a.go"
	pathKey       = "path"
	filePathKey   = "filePath"
	missingEntire = "missing"
)

const denyAnswer = `printf '%s' '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"entire stream paused this edit: \"bob\""}}'`

// A pause from check-edit is thrown (its reason the error's message), in
// both of OpenCode's shapes, for each file-editing tool; check-edit gets
// the session's folder, its ID, the tool and the files on its standard
// input, and ENTIRE_STREAM_SELF in its environment. Other tools don't run
// it.
func TestOpenCodePluginPausesWhatCheckEditPauses(t *testing.T) {
	t.Parallel()
	steps := []ocStep{
		{Shape: "v1", Tool: editTool, Session: "ses_1", Args: map[string]any{filePathKey: absA, "oldString": "x", "newString": "y"}},
		{Shape: "v2", Tool: editTool, Session: "ses_2", Args: map[string]any{pathKey: bobsFile, "oldString": "x", "newString": "y"}},
		{Shape: "v1", Tool: writeTool, Session: "ses_3", Args: map[string]any{filePathKey: "/abs/b.go", "content": "y"}},
		{Shape: "v1", Tool: "multiedit", Session: "ses_4", Args: map[string]any{filePathKey: "/abs/c.go", "edits": []any{map[string]any{filePathKey: "/abs/c.go"}}}},
		{Shape: "v2", Tool: "apply_patch", Session: "ses_5", Args: map[string]any{"patchText": "*** Begin Patch\n*** Update File: a.go\n*** End Patch"}},
		{Shape: "v2", Tool: shellTool, Session: "ses_6", Args: map[string]any{commandHook: "sed -i s/a/b/ a.go"}},
		{Shape: "v1", Tool: bashName, Session: "ses_7", Args: map[string]any{commandHook: "cat > a.go <<'EOF'\nx\nEOF", "description": writeTool}},
		{Shape: "v1", Tool: readTool, Session: "ses_8", Args: map[string]any{filePathKey: absA}},
		{Shape: "v2", Tool: "grep", Session: "ses_9", Args: map[string]any{"pattern": "x"}},
	}
	const checked = 7 // the edits and the shell commands
	got, calls := runOpenCodePlugin(t, denyAnswer, steps...)
	for i, s := range got.Steps {
		edits := i < checked
		if threw := s.Threw != nil && *s.Threw == `entire stream paused this edit: "bob"`; threw != edits {
			t.Errorf("step %d (%s): threw %v, want a throw: %v", i, steps[i].Tool, s.Threw, edits)
		}
	}
	if len(calls) != checked*3 {
		t.Fatalf("entire ran %d lines of calls, want %d calls: %q", len(calls), checked, calls)
	}
	for i := range checked {
		if args := strings.TrimSpace(calls[3*i]); args != "stream check-edit --agent opencode" {
			t.Errorf("call %d: arguments %q", i, args)
		}
		var req struct {
			Cwd       string   `json:"cwd"`
			SessionID string   `json:"session_id"`
			Tool      string   `json:"tool"`
			Paths     []string `json:"paths"`
			PatchText string   `json:"patchText"`
			Command   string   `json:"command"`
		}
		if err := json.Unmarshal([]byte(calls[3*i+1]), &req); err != nil {
			t.Fatalf("call %d: stdin %q: %v", i, calls[3*i+1], err)
		}
		if req.SessionID != steps[i].Session || req.Tool != steps[i].Tool || req.Cwd == "" {
			t.Errorf("call %d: %+v", i, req)
		}
		if i == 4 && !strings.Contains(req.PatchText, "*** Update File: a.go") || i < 4 && len(req.Paths) == 0 || i > 4 && req.Command != steps[i].Args["command"] {
			t.Errorf("call %d: no files: %+v", i, req)
		}
		if calls[3*i+2] != "self=run:checkout" {
			t.Errorf("call %d: %q", i, calls[3*i+2])
		}
	}
}

// The plugin throws only to pause: no answer, a failing or missing entire,
// an answer it can't read, or none in 5 seconds let the edit go ahead.
func TestOpenCodePluginNeverThrowsOtherwise(t *testing.T) {
	t.Parallel()
	edit := []ocStep{
		{Shape: "v1", Tool: editTool, Session: "s", Args: map[string]any{filePathKey: absA}},
		{Shape: "v2", Tool: writeTool, Session: "s", Args: map[string]any{pathKey: fileB}},
	}
	for name, script := range map[string]string{
		"no answer":     "exit 0",
		"fails":         "echo 'not logged in' >&2; exit 1",
		missingEntire:   "",
		"garbage":       "echo '{not json'",
		"ask":           `printf '%s' '{"hookSpecificOutput":{"permissionDecision":"ask","permissionDecisionReason":"x"}}'`,
		"deny, exits 1": denyAnswer + "; exit 1",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, _ := runOpenCodePlugin(t, script, edit...)
			for i, s := range got.Steps {
				if s.Threw != nil {
					t.Errorf("step %d threw %q", i, *s.Threw)
				}
			}
		})
	}
}

// A check-edit that doesn't answer is given up after 5 seconds: the edit
// goes ahead (OpenCode itself would wait for ever).
func TestOpenCodePluginTimeLimit(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("waits 9 s")
	}
	// entire runs entire-stream as its child: the grandchild here, which
	// the time limit must end too.
	pidFile := filepath.Join(t.TempDir(), "grandchild")
	start := time.Now()
	got, _ := runOpenCodePlugin(t, "sleep 30 & echo $! > '"+pidFile+"'; wait", ocStep{Shape: "v2", Tool: editTool, Session: "s", Args: map[string]any{pathKey: fileA}})
	if s := got.Steps[0]; s.Threw != nil || s.Ms < 8500 || s.Ms > 13000 {
		t.Errorf("threw %v after %d ms, want nothing after about 9 s", s.Threw, s.Ms)
	}
	if time.Since(start) > 20*time.Second {
		t.Errorf("node ran %v: the sleeping entire held it", time.Since(start))
	}
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for alive(pid) {
		if time.Now().After(deadline) {
			t.Fatalf("the grandchild (pid %d) outlived the time limit", pid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// After a shell command, check-edit's warning is added to what the model
// reads (OpenCode 1's output, 2's content), and check-edit is told it is
// after (hook_event_name) with the call's ID; other tools aren't checked
// after, and nothing is ever thrown there.
func TestOpenCodePluginWarnsAfterAShellCommand(t *testing.T) {
	t.Parallel()
	warn := `printf '%s' '{"systemMessage":"W","hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"entire stream: this command just changed \"src/a.go\""}}'`
	steps := []ocStep{
		{Shape: "v1", After: true, Tool: bashName, Session: "s1", Args: map[string]any{commandHook: "python3 make.py"}},
		{Shape: "v2", After: true, Tool: shellTool, Session: "s2", Args: map[string]any{commandHook: "python3 make.py"}},
		{Shape: "v1", After: true, Tool: editTool, Session: "s3", Args: map[string]any{filePathKey: absA}},
	}
	got, calls := runOpenCodePlugin(t, warn, steps...)
	for i, s := range got.Steps {
		if s.Threw != nil {
			t.Errorf("step %d threw %q", i, *s.Threw)
		}
	}
	if r := got.Steps[0].Result; r == nil || !strings.HasPrefix(*r, "ran\n\nentire stream: this command just changed") {
		t.Errorf("OpenCode 1's output: %v", r)
	}
	if r := got.Steps[1].Result; r == nil || !strings.Contains(*r, `"text":"ran"`) || !strings.Contains(*r, "just changed") {
		t.Errorf("OpenCode 2's content: %v", r)
	}
	if r := got.Steps[2].Result; r == nil || *r != "ran" {
		t.Errorf("an edit tool's output changed after: %v", r)
	}
	if len(calls) != 2*3 || !strings.Contains(calls[1], `"hook_event_name":"PostToolUse"`) || !strings.Contains(calls[1], `"tool_use_id":"c"`) {
		t.Errorf("entire got %q", calls)
	}
}

// The agents' limits on check-edit leave room above its own budget: a
// pause check-edit remembers (shown once) is never cut off before the
// agent gets it. OpenCode's plugin keeps its own limit; Claude Code and
// Codex the hook's timeout.
func TestHookLimitsAboveCheckEditBudget(t *testing.T) {
	t.Parallel()
	const margin = 3 * time.Second
	m := regexp.MustCompile(`const LIMIT_MS = (\d+);`).FindStringSubmatch(OpenCodePlugin)
	if m == nil {
		t.Fatal("no LIMIT_MS in the plugin")
	}
	ms, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	if limit := time.Duration(ms) * time.Millisecond; limit < CheckEditBudget+margin {
		t.Errorf("the plugin's limit %v leaves under %v above check-edit's %v", limit, margin, CheckEditBudget)
	}
	if limit := hookTimeout * time.Second; limit < CheckEditBudget+margin {
		t.Errorf("the hooks' timeout %v leaves under %v above check-edit's %v", limit, margin, CheckEditBudget)
	}
}

// A shell command's workdir (OpenCode 1's and 2's bash and shell tools) is
// where check-edit reads its relative paths from.
func TestOpenCodePluginShellWorkdir(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	steps := []ocStep{
		{Shape: "v1", Tool: bashName, Session: "s1", Cwd: dir, Args: map[string]any{commandHook: echoToA, "workdir": "sub"}},
		{Shape: "v2", Tool: shellTool, Session: "s2", Cwd: dir, Args: map[string]any{commandHook: echoToA, "workdir": filepath.Join(dir, "sub")}},
		{Shape: "v2", Tool: shellTool, Session: "s3", Cwd: dir, Args: map[string]any{commandHook: echoToA}},
	}
	_, calls := runOpenCodePlugin(t, "true", steps...)
	if len(calls) != 3*3 {
		t.Fatalf("entire got %q", calls)
	}
	for i, want := range []string{filepath.Join(dir, "sub"), filepath.Join(dir, "sub"), dir} {
		var req struct {
			Cwd string `json:"cwd"`
		}
		if err := json.Unmarshal([]byte(calls[3*i+1]), &req); err != nil || req.Cwd != want {
			t.Errorf("step %d: cwd %q (%v), want %q", i, req.Cwd, err, want)
		}
	}
}

// Values the plugin tests share.
const (
	shellTool = "shell"
	echoToA   = "echo x > a.go"
)

// A subagent's (child) session is checked as its parent's, the top of its
// parentID chain as OpenCode's client reads it, so a file the parent was
// let through isn't paused again for its subagent; with no client, the
// child's own ID is sent.
func TestOpenCodePluginSendsTheRootSession(t *testing.T) {
	t.Parallel()
	parents := map[string]string{"ses_grandchild": sesChild, sesChild: sesRoot}
	steps := []ocStep{
		{Shape: "v1", Tool: editTool, Session: "ses_grandchild", Parents: parents, Args: map[string]any{filePathKey: absA}},
		{Shape: "v2", Tool: editTool, Session: sesChild, Parents: parents, Args: map[string]any{pathKey: fileA}},
		{Shape: "v2", Tool: editTool, Session: sesRoot, Parents: parents, Args: map[string]any{pathKey: fileA}},
		{Shape: "v1", Tool: editTool, Session: sesChild, Args: map[string]any{filePathKey: absA}},
	}
	_, calls := runOpenCodePlugin(t, "true", steps...)
	if len(calls) != len(steps)*3 {
		t.Fatalf("entire got %q", calls)
	}
	for i, want := range []string{sesRoot, sesRoot, sesRoot, sesChild} {
		var req struct {
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal([]byte(calls[3*i+1]), &req); err != nil || req.SessionID != want {
			t.Errorf("step %d: session %q (%v), want %q", i, req.SessionID, err, want)
		}
	}
}

// sesChild is a subagent's session in the plugin tests.
const sesChild = "ses_child"

// sesRoot is the session a subagent belongs to in the plugin tests.
const sesRoot = "ses_root"

// A root lookup that failed isn't kept: the next call asks again and
// sends the root. A tool that isn't checked (a read) asks nothing.
func TestOpenCodePluginRetriesAFailedRootLookup(t *testing.T) {
	t.Parallel()
	parents := map[string]string{sesKid: "ses_top"}
	steps := []ocStep{
		{Shape: "v1", Tool: readTool, Session: sesKid, Parents: parents, Args: map[string]any{filePathKey: absA}},
		{Shape: "v1", Tool: editTool, Session: sesKid, Parents: parents, FailFirst: 2, Args: map[string]any{filePathKey: absA}},
		{Shape: "v1", Tool: editTool, Session: sesKid, Parents: parents, FailFirst: 2, Args: map[string]any{filePathKey: absA}},
	}
	got, calls := runOpenCodePlugin(t, "true", steps...)
	if len(calls) != 2*3 {
		t.Fatalf("entire got %q", calls)
	}
	for i, want := range []string{sesKid, "ses_top"} {
		var req struct {
			SessionID string `json:"session_id"`
		}
		if err := json.Unmarshal([]byte(calls[3*i+1]), &req); err != nil || req.SessionID != want {
			t.Errorf("edit %d: session %q (%v), want %q", i, req.SessionID, err, want)
		}
	}
	if got.ClientCalls < 3 {
		t.Errorf("the client was asked %d times: the failed lookup was kept", got.ClientCalls)
	}
}

// Values of the root-lookup tests.
const (
	sesKid   = "ses_kid"
	readTool = "read"
)

// The plugin passes the session of the agent that started OpenCode (Codex's
// CODEX_THREAD_ID, Claude Code's CLAUDE_CODE_SESSION_ID: OpenCode keeps its
// environment for plugins), so check-edit doesn't pause OpenCode about it.
func TestOpenCodePluginPassesItsParents(t *testing.T) {
	t.Setenv("CODEX_THREAD_ID", "thread-9")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "claude-9")
	_, calls := runOpenCodePlugin(t, "true", ocStep{Shape: "v1", Tool: editTool, Session: "s", Args: map[string]any{filePathKey: absA}})
	if len(calls) != 3 || !strings.Contains(calls[1], `"parent_codex":"thread-9"`) || !strings.Contains(calls[1], `"parent_claude":"claude-9"`) {
		t.Errorf("entire got %q", calls)
	}
}
