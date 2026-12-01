//nolint:goconst // the fake writes stream-JSON as Claude does, key by key
package streamtest

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// fakeClaudeEnv names the scenario file FakeClaudeHelper plays.
const fakeClaudeEnv = "ENTIRE_STREAM_TEST_FAKE_CLAUDE"

// FakeClaudeVersion is the fake's version unless a scenario says another:
// the console's minimum.
const FakeClaudeVersion = "2.1.333"

// ClaudeScenario is what the fake claude does.
type ClaudeScenario struct {
	Version        string                `json:"version,omitempty"`
	InitVersion    string                `json:"initVersion,omitempty"` // init's claude_code_version, when it differs from --version's
	Commands       []string              `json:"commands,omitempty"`    // init's slash_commands
	Hidden         []string              `json:"hidden,omitempty"`      // init's terminal_slash_commands
	PermissionMode string                `json:"permissionMode,omitempty"`
	ExitAtStart    *FakeExit             `json:"exitAtStart,omitempty"` // a crash before reading anything
	Hang           bool                  `json:"hang,omitempty"`        // ignore SIGTERM, and keep running once stdin closes
	Child          bool                  `json:"child,omitempty"`       // start a long-running child (a tool's command), its pid in "childpid"
	Turns          map[string][]FakeStep `json:"turns"`                 // by prompt text; "*" for any other
	// Expand is a custom slash command's expanded prompt, which Claude
	// echoes in its place; any other slash command is not echoed.
	Expand map[string]string `json:"expand,omitempty"`
}

// FakeExit is an exit with code, after writing Stderr's lines.
type FakeExit struct {
	Code   int    `json:"code"`
	Stderr string `json:"stderr,omitempty"`
}

// FakeStep is one step of a turn.
type FakeStep struct {
	Text        string          `json:"text,omitempty"`        // an assistant text
	Tool        string          `json:"tool,omitempty"`        // an assistant tool_use
	Input       json.RawMessage `json:"input,omitempty"`       // its input
	ID          string          `json:"id,omitempty"`          // its tool_use_id
	Parent      string          `json:"parent,omitempty"`      // parent_tool_use_id: inside that Agent call
	AgentID     string          `json:"agentId,omitempty"`     // the subagent it runs in (agent_id)
	Task        string          `json:"task,omitempty"`        // task_started for Agent call ID, described so; AgentID is its task_id
	Ask         bool            `json:"ask,omitempty"`         // can_use_tool for Tool and Input, then wait for the answer
	Block       bool            `json:"block,omitempty"`       // a foreground tool that runs until interrupted
	Background  []string        `json:"background,omitempty"`  // background_tasks_changed with these descriptions
	Local       string          `json:"local,omitempty"`       // a local command's synthetic reply
	Unavailable string          `json:"unavailable,omitempty"` // "/help": its unavailable_headless reply
	Reset       string          `json:"reset,omitempty"`       // conversation_reset: the session continues as this ID
	Result      string          `json:"result,omitempty"`      // end the turn: "success" (default), or "<subtype> <terminal_reason>"
	Exit        *FakeExit       `json:"exit,omitempty"`        // exit now
	SleepMS     int             `json:"sleepMs,omitempty"`
}

// ConsoleRun is a fake claude set up for entire stream claude --console.
type ConsoleRun struct {
	Home     string // Claude's home
	ArgsFile string // its arguments, one per line, once it ran
	StdinLog string // every line it read on stdin
}

// ConsoleClaude puts a fake claude playing sc first on PATH, with LiveEnv
// (dir, api). The calling package defines TestFakeClaudeHelper.
func ConsoleClaude(t *testing.T, dir, api string, sc ClaudeScenario) ConsoleRun {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// No race detector's exit sleep (1 s) in the fake.
	fake := Script(t, "claude", "GORACE=\"${GORACE:+$GORACE }atexit_sleep_ms=0\" exec '"+self+"' -test.run='^TestFakeClaudeHelper$' -- \"$@\"\n")
	base := t.TempDir()
	r := ConsoleRun{Home: filepath.Join(base, "claude-home"), ArgsFile: filepath.Join(base, "args"), StdinLog: filepath.Join(base, "stdin.jsonl")}
	data, err := json.Marshal(sc)
	if err != nil {
		t.Fatal(err)
	}
	scenario := filepath.Join(base, "scenario.json")
	if err := os.WriteFile(scenario, data, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(fakeClaudeEnv, scenario)
	LiveEnv(t, dir, fake, api, r.Home)
	return r
}

// FakeClaudeHelper is the fake claude, run by ConsoleClaude's script: with
// fakeClaudeEnv set it plays the scenario and exits; else the test is
// skipped.
func FakeClaudeHelper(t *testing.T) {
	path, ok := os.LookupEnv(fakeClaudeEnv)
	if !ok {
		t.Skip("the fake claude of ConsoleClaude")
	}
	os.Exit(runFakeClaude(path, flag.Args()))
}

type fakeClaude struct {
	sc      ClaudeScenario
	dir     string // the scenario's folder: args, stdin.jsonl
	id      string // the session
	replay  bool
	out     *json.Encoder
	outMu   sync.Mutex
	in      chan map[string]any
	n       int // transcript lines written
	pending []map[string]any
}

func runFakeClaude(path string, args []string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	f := &fakeClaude{dir: filepath.Dir(path), out: json.NewEncoder(os.Stdout), in: make(chan map[string]any)}
	if err := json.Unmarshal(data, &f.sc); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if f.sc.Version == "" {
		f.sc.Version = FakeClaudeVersion
	}
	if slices.Contains(args, "--version") {
		fmt.Printf("%s (Claude Code)\n", f.sc.Version)
		return 0
	}
	_ = os.WriteFile(filepath.Join(f.dir, "env"), []byte(strings.Join(os.Environ(), "\n")+"\n"), 0o600) //nolint:errcheck // as above
	_ = os.WriteFile(filepath.Join(f.dir, "pid"), []byte(strconv.Itoa(os.Getpid())), 0o600)             //nolint:errcheck // the test reads it
	_ = os.WriteFile(filepath.Join(f.dir, "args"), []byte(strings.Join(args, "\n")+"\n"), 0o600)        //nolint:errcheck // as above
	for i, a := range args {
		if (a == "--session-id" || a == "--resume") && i+1 < len(args) {
			f.id = args[i+1]
		}
	}
	f.replay = slices.Contains(args, "--replay-user-messages")
	if e := f.sc.ExitAtStart; e != nil {
		fmt.Fprint(os.Stderr, e.Stderr)
		return e.Code
	}
	if f.sc.Hang {
		signal.Ignore(syscall.SIGTERM)
	}
	if f.sc.Child {
		child := exec.Command("sleep", "60") //nolint:noctx // a tool's command, in claude's process group
		if err := child.Start(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		_ = os.WriteFile(filepath.Join(f.dir, "childpid"), []byte(strconv.Itoa(child.Process.Pid)), 0o600) //nolint:errcheck // the test reads it
	}
	go f.read()
	for {
		msg, ok := f.next(true) // prompts queued during a turn first
		if !ok && f.sc.Hang {
			time.Sleep(time.Hour) // until killed
		}
		if !ok {
			return 0
		}
		if code, exit := f.handle(msg); exit {
			return code
		}
	}
}

// read logs and decodes stdin's lines; the channel closes at EOF.
func (f *fakeClaude) read() {
	defer close(f.in)
	log, _ := os.OpenFile(filepath.Join(f.dir, "stdin.jsonl"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600) //nolint:errcheck // the test notices a missing log
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 8<<20)
	for sc.Scan() {
		_, _ = log.Write(append(sc.Bytes(), '\n')) //nolint:errcheck // as above
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) == nil {
			f.in <- m
		}
	}
	_ = log.Close()
}

func (f *fakeClaude) emit(v map[string]any) {
	if _, ok := v["session_id"]; !ok {
		v["session_id"] = f.id
	}
	f.outMu.Lock()
	err := f.out.Encode(v)
	f.outMu.Unlock()
	if err != nil {
		os.Exit(3) // the host is gone
	}
}

func promptText(m map[string]any) string {
	msg, ok := m["message"].(map[string]any)
	if !ok {
		return ""
	}
	s, ok := msg["content"].(string)
	if !ok {
		return ""
	}
	return s
}

// handle is a line read while idle.
func (f *fakeClaude) handle(m map[string]any) (code int, exit bool) {
	switch m["type"] {
	case "user":
		return f.turn(promptText(m))
	case "control_request":
		f.ackControl(m)
	}
	return 0, false
}

func (f *fakeClaude) ackControl(m map[string]any) {
	f.emit(map[string]any{"type": "control_response", "response": map[string]any{
		"subtype": "success", "request_id": m["request_id"], "response": map[string]any{"still_queued": []any{}}}})
}

// next is the next stdin line: queued during a wait, else read now; ok is
// false at EOF.
func (f *fakeClaude) next(block bool) (m map[string]any, ok bool) {
	if len(f.pending) > 0 {
		m, f.pending = f.pending[0], f.pending[1:]
		return m, true
	}
	if !block {
		select {
		case m, ok := <-f.in:
			return m, ok
		default:
			return nil, true
		}
	}
	m, ok = <-f.in
	return m, ok
}

// turn plays prompt's steps and the steps of prompts that join it.
func (f *fakeClaude) turn(prompt string) (code int, exit bool) {
	f.emit(map[string]any{"type": "system", "subtype": "init", "cwd": mustGetwd(), "claude_code_version": or(f.sc.InitVersion, f.sc.Version),
		"permissionMode": or(f.sc.PermissionMode, "default"), "slash_commands": f.sc.Commands,
		"terminal_slash_commands": f.sc.Hidden, "skills": []string{}})
	steps := f.takeIn(prompt)
	for len(steps) > 0 {
		s := steps[0]
		steps = steps[1:]
		if s.SleepMS > 0 {
			time.Sleep(time.Duration(s.SleepMS) * time.Millisecond)
		}
		switch {
		case s.Exit != nil:
			fmt.Fprint(os.Stderr, s.Exit.Stderr)
			return s.Exit.Code, true
		case s.Result != "":
			f.result(s.Result)
			return 0, false
		case s.Reset != "":
			f.emit(map[string]any{"type": "conversation_reset", "new_conversation_id": "00000000-0000-4000-8000-00000000c1ea", "trigger": "clear"})
			f.id = s.Reset // the next line carries it: an init, as Claude's after /clear
			f.emit(map[string]any{"type": "system", "subtype": "init", "cwd": mustGetwd(), "claude_code_version": f.sc.Version,
				"permissionMode": or(f.sc.PermissionMode, "default"), "slash_commands": f.sc.Commands,
				"terminal_slash_commands": f.sc.Hidden, "skills": []string{}})
		case s.Local != "":
			f.emit(map[string]any{"type": "assistant", "message": map[string]any{"model": "<synthetic>", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": s.Local}}}, "parent_tool_use_id": nil,
				"local_command_run": map[string]any{"command": strings.TrimPrefix(prompt, "/")}})
		case s.Unavailable != "":
			f.emit(map[string]any{"type": "assistant", "message": map[string]any{"model": "<synthetic>", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": s.Unavailable + " isn't available in this environment."}}},
				"parent_tool_use_id": nil, "local_command_outcome": map[string]any{"kind": "unavailable_headless"}})
		case s.Background != nil:
			var tasks []any
			for i, d := range s.Background {
				tasks = append(tasks, map[string]any{"task_id": fmt.Sprintf("bg%d", i), "task_type": "local_bash", "description": d})
			}
			f.emit(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": tasks})
		case s.Text != "":
			f.emit(map[string]any{"type": "assistant", "message": map[string]any{"model": "claude-haiku-5-5", "role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": s.Text}}}, "parent_tool_use_id": nilIfEmpty(s.Parent)})
			f.transcript("assistant", s.Text)
		case s.Tool != "":
			if aborted := f.tool(s); aborted {
				return 0, false
			}
		}
		// A prompt sent meanwhile is taken in after this step and joins the turn.
		for {
			m, ok := f.next(false)
			if m == nil || !ok {
				break
			}
			switch m["type"] {
			case "user":
				steps = append(steps, f.takeIn(promptText(m))...)
			case "control_request":
				f.ackControl(m) // an interrupt between steps ends the turn
				f.result("error_during_execution aborted_streaming")
				return 0, false
			}
		}
	}
	f.result("success")
	return 0, false
}

// takeIn echoes prompt (isReplay; a custom command as its expansion, any
// other slash command not at all), writes it to the transcript and
// returns its steps.
func (f *fakeClaude) takeIn(prompt string) []FakeStep {
	echo, ok := prompt, true
	if strings.HasPrefix(prompt, "/") {
		echo, ok = f.sc.Expand[prompt]
	}
	if f.replay && ok {
		f.emit(map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": echo}, "parent_tool_use_id": nil, "isReplay": true})
	}
	f.transcript("user", prompt)
	if steps, ok := f.sc.Turns[prompt]; ok {
		return slices.Clone(steps)
	}
	return slices.Clone(f.sc.Turns["*"])
}

// tool emits a tool call, its permission request when asked, and waits for
// the answer or an interrupt; aborted is true when an interrupt ended the
// turn.
func (f *fakeClaude) tool(s FakeStep) (aborted bool) {
	input := s.Input
	if input == nil {
		input = json.RawMessage(`{}`)
	}
	msg := map[string]any{"type": "assistant", "message": map[string]any{"model": "claude-haiku-5-5", "role": "assistant",
		"content": []any{map[string]any{"type": "tool_use", "id": s.ID, "name": s.Tool, "input": input}}}, "parent_tool_use_id": nilIfEmpty(s.Parent)}
	if s.AgentID != "" && s.Parent != "" {
		msg["agent_id"] = s.AgentID
	}
	f.emit(msg)
	if s.Task != "" {
		f.emit(map[string]any{"type": "system", "subtype": "task_started", "task_id": s.AgentID, "tool_use_id": s.ID,
			"description": s.Task, "subagent_type": "general-purpose", "is_backgrounded": false, "task_type": "local_agent"})
	}
	if !s.Ask && !s.Block {
		return false
	}
	requestID := "req-" + s.ID
	if s.Ask {
		req := map[string]any{"subtype": "can_use_tool", "tool_name": s.Tool, "display_name": s.Tool, "input": input, "tool_use_id": s.ID,
			"permission_suggestions": []any{map[string]any{"type": "addRules", "behavior": "allow", "destination": "localSettings",
				"rules": []any{map[string]any{"toolName": s.Tool}}}}}
		if s.AgentID != "" {
			req["agent_id"] = s.AgentID
		}
		f.emit(map[string]any{"type": "control_request", "request_id": requestID, "request": req})
	}
	for {
		m, ok := f.next(true)
		if !ok { // stdin closed: finish the turn
			return false
		}
		switch m["type"] {
		case "user":
			f.pending = append(f.pending, m) // taken in after this step
		case "control_request":
			f.ackControl(m)
			f.emit(map[string]any{"type": "user", "message": map[string]any{"role": "user",
				"content": []any{map[string]any{"type": "text", "text": "[Request interrupted by user for tool use]"}}}, "parent_tool_use_id": nil})
			f.result("error_during_execution aborted_tools")
			return true
		case "control_response":
			resp, isMap := m["response"].(map[string]any)
			if isMap && resp["request_id"] == requestID && !s.Block {
				f.emit(m) // Claude echoes the answer, as in the spike
				return false
			}
		}
	}
}

func (f *fakeClaude) result(kind string) {
	subtype, reason, _ := strings.Cut(kind, " ")
	if reason == "" {
		reason = "completed"
	}
	f.emit(map[string]any{"type": "result", "subtype": subtype, "is_error": subtype != "success", "terminal_reason": reason, "num_turns": 1})
}

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]`)

// transcript appends a user or assistant line to the session's transcript.
func (f *fakeClaude) transcript(role, text string) {
	cwd := mustGetwd()
	home := os.Getenv(ClaudeHomeEnv)
	store := filepath.Join(home, "projects", nonAlnum.ReplaceAllString(cwd, "-"))
	f.n++
	line := map[string]any{"parentUuid": nil, "isSidechain": false, "type": role, "cwd": cwd, "sessionId": f.id,
		"uuid": fmt.Sprintf("00000000-0000-4000-8000-%012d", f.n), "timestamp": time.Now().UTC().Format(time.RFC3339Nano)}
	if role == "user" {
		line["message"] = map[string]any{"role": "user", "content": text}
	} else {
		line["message"] = map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": text}}}
	}
	data := []byte(marshal(line))
	_ = os.MkdirAll(store, 0o700) //nolint:errcheck // the next write fails visibly
	file, err := os.OpenFile(filepath.Join(store, f.id+".jsonl"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return
	}
	_, _ = file.Write(append(data, '\n')) //nolint:errcheck // the stream test notices
	_ = file.Close()
}

func mustGetwd() string {
	wd, err := os.Getwd()
	if err != nil {
		panic(err)
	}
	if r, err := filepath.EvalSymlinks(wd); err == nil {
		return r
	}
	return wd
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func or(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// StdinLines returns what the fake claude read, one decoded line each.
func (r ConsoleRun) StdinLines(t *testing.T) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(r.StdinLog)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

// Prompts returns the prompts written to the fake claude, in order.
func (r ConsoleRun) Prompts(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, m := range r.StdinLines(t) {
		if m["type"] == "user" {
			out = append(out, promptText(m))
		}
	}
	return out
}

// SessionID waits for the fake claude to run and returns its session
// (--session-id or --resume).
func (r ConsoleRun) SessionID(t *testing.T) string {
	t.Helper()
	var id string
	WaitFor(t, "the fake claude's arguments", func() bool {
		for i, a := range r.AgentArgs(t) {
			if (a == "--session-id" || a == "--resume") && i+1 < len(r.AgentArgs(t)) {
				id = r.AgentArgs(t)[i+1]
			}
		}
		return id != ""
	})
	return id
}

// AgentArgs returns the arguments the fake claude ran with, or nil when it
// didn't run.
func (r ConsoleRun) AgentArgs(t *testing.T) []string {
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

// PID waits for the fake claude to run and returns its process ID.
func (r ConsoleRun) PID(t *testing.T) int {
	t.Helper()
	path := filepath.Join(filepath.Dir(r.ArgsFile), "pid")
	var pid int
	WaitFor(t, "the fake claude's pid", func() bool {
		data, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(string(data))
		return err == nil
	})
	return pid
}

// Env returns the environment the fake claude last ran with.
func (r ConsoleRun) Env(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(filepath.Dir(r.ArgsFile), "env"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// ChildPID waits for the fake claude's child (ClaudeScenario.Child) and
// returns its process ID.
func (r ConsoleRun) ChildPID(t *testing.T) int {
	t.Helper()
	path := filepath.Join(filepath.Dir(r.ArgsFile), "childpid")
	var pid int
	WaitFor(t, "the fake claude's child", func() bool {
		data, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(string(data))
		return err == nil
	})
	return pid
}
