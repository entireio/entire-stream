//nolint:goconst // the fake writes stream-JSON as Claude does, key by key
package streamtest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The end-to-end tests' fakes are the test binary itself, copied onto PATH
// as claude and entire (Go, so they run on Windows too): a package's
// TestMain calls RunFake first, which plays the fake its name says.

// The fakes' environment: the fake claude's scenario file, and the fake
// entire's token file (switch the login by rewriting it; none: not logged
// in).
const (
	FakeClaudeEnv = "ENTIRE_STREAM_TEST_CLAUDE"
	FakeTokenEnv  = "ENTIRE_STREAM_TEST_TOKEN_FILE"
)

// FakeClaudeVersion is the fake's version unless a scenario says another.
const FakeClaudeVersion = "2.1.3"

// RunFake plays the fake this process's name says (claude, entire) and
// exits; it returns for anything else (the tests themselves).
func RunFake() {
	if pidFile, ok := os.LookupEnv(fakeChildEnv); ok {
		runFakeChild(pidFile)
	}
	switch strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe") {
	case claudeCmd:
		os.Exit(runFakeClaude(os.Args[1:]))
	case "entire":
		os.Exit(runFakeEntire(os.Args[1:]))
	}
}

// InstallFakes copies the test binary into a new folder as claude and
// entire, and returns the folder (for the front of PATH).
func InstallFakes(t *testing.T) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, name := range []string{claudeCmd, "entire"} {
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		copyFile(t, self, filepath.Join(dir, name))
	}
	return dir
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	if os.Link(from, to) == nil {
		return
	}
	in, err := os.Open(from)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

// runFakeEntire answers `entire [--context X] auth token` with the token
// file's token, or "not logged in"; `entire version` with a version.
func runFakeEntire(args []string) int {
	switch {
	case slices.Contains(args, "token"):
		data, err := os.ReadFile(os.Getenv(FakeTokenEnv))
		if token := strings.TrimSpace(string(data)); err == nil && token != "" {
			fmt.Println(token)
			return 0
		}
		fmt.Fprintln(os.Stderr, "Error: not logged in; run entire login")
		return 1
	case slices.Contains(args, "version"):
		fmt.Println("entire 0.0.0-test")
		return 0
	}
	fmt.Fprintf(os.Stderr, "unexpected %v\n", args)
	return 2
}

// ClaudeScenario is what the fake claude does.
type ClaudeScenario struct {
	Version        string `json:"version,omitempty"`
	PermissionMode string `json:"permission_mode,omitempty"`
	// Modes is the permission mode a prompt's turn reports, by prompt
	// (PermissionMode, else "default", for the others).
	Modes map[string]string     `json:"modes,omitempty"`
	Turns map[string][]FakeStep `json:"turns"` // by prompt; "*" for any other
	// Linger keeps the fake running once its stdin ended, as Claude
	// finishing a tool would: only a signal ends it then.
	Linger bool `json:"linger,omitempty"`
	// SoreAfterInterrupt makes the fake exit 1 at its stdin's end once a
	// turn was interrupted, as Claude 2.1.337 does.
	SoreAfterInterrupt bool `json:"sore_after_interrupt,omitempty"`
	// Child makes the fake start a child (as Claude starts a tool's
	// shell) that ignores SIGTERM and runs until killed, its pid in the
	// fake's folder (ChildPID).
	Child bool `json:"child,omitempty"`
}

// fakeChildEnv makes the fake binary the fake claude's child: its value is
// the file its pid goes to.
const fakeChildEnv = "ENTIRE_STREAM_TEST_CLAUDE_CHILD"

// runFakeChild is the fake claude's child: it ignores SIGTERM, says its
// pid, and runs until killed (an hour at most).
func runFakeChild(pidFile string) {
	signal.Ignore(syscall.SIGTERM)
	_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600) //nolint:errcheck // the test notices
	time.Sleep(time.Hour)
	os.Exit(0)
}

// FakeStep is one step of a turn.
type FakeStep struct {
	Text  string `json:"text,omitempty"`  // an assistant text
	Tool  string `json:"tool,omitempty"`  // a tool call
	Input string `json:"input,omitempty"` // its command
	Ask   bool   `json:"ask,omitempty"`   // ask permission for it, then wait for the answer
	Block bool   `json:"block,omitempty"` // a tool that runs until interrupted
}

// ConsoleClaude is a fake claude for --console, playing a scenario.
type ConsoleClaude struct {
	Dir string // its files: args, stdin.jsonl, pid
}

// NewConsoleClaude writes sc for the fake claude (FakeClaudeEnv).
func NewConsoleClaude(t *testing.T, sc ClaudeScenario) ConsoleClaude {
	t.Helper()
	dir := t.TempDir()
	data, err := json.Marshal(sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "scenario.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(FakeClaudeEnv, filepath.Join(dir, "scenario.json"))
	return ConsoleClaude{Dir: dir}
}

// Args returns the arguments the fake claude last ran with (not
// --version), nil when it didn't run.
func (c ConsoleClaude) Args(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.Dir, "args"))
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// Stdin returns the lines the fake claude read, decoded.
func (c ConsoleClaude) Stdin(t *testing.T) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.Dir, "stdin.jsonl"))
	if err != nil {
		return nil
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

// Turns returns the prompts the fake claude started a turn for, in order.
func (c ConsoleClaude) Turns(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.Dir, "turns"))
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// PID returns the fake claude's process ID, 0 before it ran.
func (c ConsoleClaude) PID() int { return c.pidIn("pid") }

// ChildPID returns the process ID of the fake claude's child (Child), 0
// before it ran.
func (c ConsoleClaude) ChildPID() int { return c.pidIn("child.pid") }

// Runs returns the fake claude's runs in order (not --version): "start
// <pid>" as one starts, "end <pid>" as one ends by itself.
func (c ConsoleClaude) Runs() []string {
	data, err := os.ReadFile(filepath.Join(c.Dir, "runs"))
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func (c ConsoleClaude) pidIn(name string) int {
	data, err := os.ReadFile(filepath.Join(c.Dir, name))
	if err != nil {
		return 0
	}
	pid, _ := strconv.Atoi(string(data)) //nolint:errcheck // 0 is "not yet"
	return pid
}

type fakeClaude struct {
	sc   ClaudeScenario
	dir  string
	id   string
	out  *json.Encoder
	in   chan map[string]any
	n    int
	held []map[string]any // prompts read during a step, taken in after it
	// interrupted: the last turn ended by an interrupt; a held prompt then
	// waits heldAfterInterrupt, as Claude winds the aborted turn down
	interrupted     bool
	everInterrupted bool // a turn ended by an interrupt, ever
}

// heldAfterInterrupt is how long the fake takes before it takes in a prompt
// held during a turn that was interrupted: real Claude needs a moment (and a
// model's reply before any tool) before the next turn does anything.
const heldAfterInterrupt = time.Second

func runFakeClaude(args []string) int {
	path := os.Getenv(FakeClaudeEnv)
	data, err := os.ReadFile(path)
	f := &fakeClaude{dir: filepath.Dir(path), out: json.NewEncoder(os.Stdout), in: make(chan map[string]any)}
	if err != nil || json.Unmarshal(data, &f.sc) != nil {
		fmt.Fprintln(os.Stderr, "fake claude: no scenario")
		return 2
	}
	if slices.Contains(args, "--version") {
		fmt.Printf("%s (Claude Code)\n", or(f.sc.Version, FakeClaudeVersion))
		return 0
	}
	_ = os.WriteFile(filepath.Join(f.dir, "args"), []byte(strings.Join(args, "\n")+"\n"), 0o600) //nolint:errcheck // the test notices
	_ = os.WriteFile(filepath.Join(f.dir, "pid"), []byte(strconv.Itoa(os.Getpid())), 0o600)      //nolint:errcheck // as above
	f.logRun("start")
	defer f.logRun("end")
	if f.sc.Child {
		child := exec.Command(os.Args[0]) //nolint:noctx // the test binary, as the fake's child; killed with Claude's group
		child.Env = append(os.Environ(), fakeChildEnv+"="+filepath.Join(f.dir, "child.pid"))
		if err := child.Start(); err != nil {
			fmt.Fprintln(os.Stderr, "fake claude: start the child:", err)
			return 2
		}
	}
	for i, a := range args {
		if (a == "--session-id" || a == "--resume") && i+1 < len(args) {
			f.id = args[i+1]
		}
	}
	go f.read()
	for {
		m, ok := f.next()
		if !ok && f.sc.Linger {
			time.Sleep(time.Hour) // until a signal ends it
		}
		if !ok && f.sc.SoreAfterInterrupt && f.everInterrupted {
			return 1
		}
		if !ok {
			return 0
		}
		if m["type"] == "user" {
			f.turn(promptText(m))
		}
	}
}

// logRun appends "<what> <pid>" to the runs log (Runs).
func (f *fakeClaude) logRun(what string) {
	if log, err := os.OpenFile(filepath.Join(f.dir, "runs"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600); err == nil {
		_, _ = fmt.Fprintf(log, "%s %d\n", what, os.Getpid())
		_ = log.Close()
	}
}

// read logs and decodes stdin's lines; the channel closes at its end.
func (f *fakeClaude) read() {
	defer close(f.in)
	log, _ := os.OpenFile(filepath.Join(f.dir, "stdin.jsonl"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600) //nolint:errcheck // the test notices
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

func (f *fakeClaude) next() (map[string]any, bool) {
	if len(f.held) > 0 && f.interrupted {
		time.Sleep(heldAfterInterrupt)
	}
	f.interrupted = false
	if len(f.held) > 0 {
		m := f.held[0]
		f.held = f.held[1:]
		return m, true
	}
	m, ok := <-f.in
	return m, ok
}

func (f *fakeClaude) emit(v map[string]any) {
	v["session_id"] = f.id
	if err := f.out.Encode(v); err != nil {
		os.Exit(3) // the host is gone
	}
}

func promptText(m map[string]any) string {
	msg, _ := m["message"].(map[string]any) //nolint:errcheck // a test fake
	s, _ := msg["content"].(string)         //nolint:errcheck // as above
	return s
}

// turn plays prompt's steps: init, each step, the result.
func (f *fakeClaude) turn(prompt string) {
	// Each transcript line is written before what the host prints: a test
	// that ends on the print can't race the write (its folder's removal).
	if log, err := os.OpenFile(filepath.Join(f.dir, "turns"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600); err == nil {
		_, _ = log.WriteString(prompt + "\n") //nolint:errcheck // the test notices
		_ = log.Close()
	}
	f.transcript("user", prompt)
	f.emit(map[string]any{"type": "system", "subtype": "init", "claude_code_version": or(f.sc.Version, FakeClaudeVersion),
		"permissionMode": or(f.sc.Modes[prompt], or(f.sc.PermissionMode, "default")), "model": "claude-haiku"})
	steps, ok := f.sc.Turns[prompt]
	if !ok {
		steps = f.sc.Turns["*"]
	}
	for i, s := range steps {
		switch {
		case s.Text != "":
			f.transcript("assistant", s.Text)
			f.emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant",
				"content": []any{map[string]any{"type": "text", "text": s.Text}}}, "parent_tool_use_id": nil})
		case s.Tool != "":
			if f.tool(fmt.Sprintf("tu%d", i), s) {
				return // interrupted
			}
		}
	}
	f.result("success", "completed")
}

// tool calls s.Tool; with Ask it waits for the answer, with Block for an
// interrupt (true).
func (f *fakeClaude) tool(id string, s FakeStep) (interrupted bool) {
	input := map[string]any{"command": s.Input}
	f.emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant",
		"content": []any{map[string]any{"type": "tool_use", "id": id, "name": s.Tool, "input": input}}}, "parent_tool_use_id": nil})
	if !s.Ask && !s.Block {
		return false
	}
	requestID := "req-" + id
	if s.Ask {
		f.emit(map[string]any{"type": "control_request", "request_id": requestID, "request": map[string]any{
			"subtype": "can_use_tool", "tool_name": s.Tool, "input": input, "tool_use_id": id}})
	}
	for {
		m, ok := <-f.in
		if !ok {
			return false
		}
		switch m["type"] {
		case "user":
			f.held = append(f.held, m)
		case "control_request":
			f.emit(map[string]any{"type": "control_response", "response": map[string]any{"subtype": "success", "request_id": m["request_id"]}})
			f.result("error_during_execution", "aborted_tools")
			f.interrupted, f.everInterrupted = true, true
			return true
		case "control_response":
			resp, _ := m["response"].(map[string]any) //nolint:errcheck // a test fake
			if s.Ask && resp["request_id"] == requestID {
				answer, _ := resp["response"].(map[string]any) //nolint:errcheck // as above
				f.emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant",
					"content": []any{map[string]any{"type": "text", "text": "tool " + fmt.Sprint(answer["behavior"])}}}, "parent_tool_use_id": nil})
				return false
			}
		}
	}
}

func (f *fakeClaude) result(subtype, reason string) {
	f.emit(map[string]any{"type": "result", "subtype": subtype, "terminal_reason": reason})
}

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]`)

// transcript appends a line to the session's transcript, where claude
// keeps it: <CLAUDE_CONFIG_DIR>/projects/<folder's name>/<id>.jsonl.
func (f *fakeClaude) transcript(role, text string) {
	cwd, err := os.Getwd()
	if err != nil {
		return
	}
	if r, err := filepath.EvalSymlinks(cwd); err == nil {
		cwd = r
	}
	store := filepath.Join(os.Getenv(ClaudeHomeEnv), "projects", nonAlnum.ReplaceAllString(cwd, "-"))
	f.n++
	line := map[string]any{"parentUuid": nil, "isSidechain": false, "type": role, "cwd": cwd, "sessionId": f.id,
		"uuid": fmt.Sprintf("00000000-0000-4000-8000-%012d", f.n), "timestamp": time.Now().UTC().Format(time.RFC3339Nano)}
	if role == "user" {
		line["message"] = map[string]any{"role": "user", "content": text}
	} else {
		line["message"] = map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": text}}}
	}
	data, err := json.Marshal(line)
	if err != nil {
		return
	}
	_ = os.MkdirAll(store, 0o700) //nolint:errcheck // the stream test notices
	file, err := os.OpenFile(filepath.Join(store, f.id+".jsonl"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return
	}
	_, _ = file.Write(append(data, '\n')) //nolint:errcheck // as above
	_ = file.Close()
}

func or(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

// BuildStream builds the entire stream binary into a new folder once per
// test binary run (dir: the caller's, kept until it ends) and returns its
// path.
func BuildStream(dir string) (string, error) {
	bin := filepath.Join(dir, "entire-stream")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "github.com/entireio/entire-stream/cmd/entire-stream") //nolint:noctx // once, at the start
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("go build: %w\n%s", err, out)
	}
	return bin, nil
}

// ConsoleEnv is the environment `entire stream claude --console` runs in,
// end to end: the current folder is dir, the fakes (InstallFakes) first on
// PATH, the fake entire's token in a file whose path it returns (token
// written there), Claude's home a new folder, the stream going to api, the
// console's per-user folder in a short new folder (a socket's path is at
// most 104 bytes on macOS), and no race detector's exit wait in the fakes.
// Tests using it don't run in parallel.
func ConsoleEnv(t *testing.T, dir, api, token string) (tokenFile string) {
	t.Helper()
	tokenFile = filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(FakeTokenEnv, tokenFile)
	t.Setenv("PATH", InstallFakes(t)+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(ClaudeHomeEnv, t.TempDir())
	t.Setenv(apiEnv, api)
	t.Setenv(repoIDEnv, repoID)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	run := shortTempDir(t)
	switch runtime.GOOS {
	case "windows":
		t.Setenv("TMP", run)
		t.Setenv("TEMP", run)
	default:
		t.Setenv("TMPDIR", run)
		t.Setenv("XDG_RUNTIME_DIR", run)
	}
	t.Chdir(dir)
	return tokenFile
}

// shortTempDir is a new folder with a short path, removed after the test.
func shortTempDir(t *testing.T) string {
	t.Helper()
	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	dir, err := os.MkdirTemp(base, "es") //nolint:usetesting // t.TempDir is too long for a socket's path on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopHosts(dir)
		_ = os.RemoveAll(dir)
	})
	return dir
}

// stopHosts kills the console hosts registered in the per-user folder in
// dir (a test that failed may leave one running, detached); each host's
// watcher, or job object, then stops its fake claude. An entry is a host's
// only while its socket answers: a crashed host's entry stays, and its pid
// may be another process's by now.
func stopHosts(dir string) {
	entries, err := filepath.Glob(filepath.Join(dir, "entire-stream*", "hosts", "*.json"))
	if err != nil {
		return
	}
	for _, e := range entries {
		data, err := os.ReadFile(e)
		var h struct {
			PID    int    `json:"pid"`
			Socket string `json:"socket"`
		}
		if err != nil || json.Unmarshal(data, &h) != nil || h.PID <= 0 {
			continue
		}
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "unix", h.Socket)
		if err != nil {
			continue
		}
		_ = conn.Close()
		if p, err := os.FindProcess(h.PID); err == nil {
			_ = p.Kill() //nolint:errcheck // gone already is as good
		}
	}
}
