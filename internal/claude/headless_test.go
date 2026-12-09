//nolint:goconst // the tests' literal inputs and outputs, as written
package claude

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// headlessHelperEnv makes TestHeadlessHelper, run as a process of its own,
// a scripted headless Claude: its value is the mode.
const headlessHelperEnv = "ENTIRE_STREAM_TEST_HEADLESS"

// floodLines is how many messages the "flood" mode writes before exiting.
const floodLines = 400

// headlessChildPidEnv names the file the "orphan" mode writes its child's pid to.
const headlessChildPidEnv = "ENTIRE_STREAM_TEST_HEADLESS_CHILD_PID"

// TestHeadlessHelper is the fake headless Claude of these tests:
//   - "echo": each prompt is a turn (init, the prompt as text, result);
//     an answer to a permission is echoed back as text; exit at EOF.
//   - "ask": the first prompt's turn asks for Bash and waits for the answer.
//   - "hold": a prompt's turn waits for an interrupt (then aborted_tools);
//     exit at EOF.
//   - "deaf": reads nothing more after the first prompt's init and never
//     exits by itself.
//   - "fail": writes two stderr lines and exits 3.
//   - "orphan": leaves a child holding stdout (its pid in the file named by
//     headlessChildPidEnv) and exits 0.
//   - "linger": the orphan's child: sleeps.
//   - "flood": writes floodLines messages of about 400 bytes and exits at once.
//   - "queue": the first prompt's turn waits for an interrupt (then
//     aborted_tools); prompts read meanwhile queue, as Claude keeps a prompt
//     typed mid-turn, and each runs a whole turn once nothing more is read
//     (at stdin's end, where Claude drains its input): a queued prompt
//     shows only if it was left to run.
//   - "lazy": every prompt queues as in "queue": no turn starts before
//     stdin's end.
//   - "sore": as "hold", but exits 1 at stdin's end once a turn was
//     interrupted, as Claude 2.1.337 does.
func TestHeadlessHelper(t *testing.T) {
	mode, ok := os.LookupEnv(headlessHelperEnv)
	if !ok {
		t.Skip("the fake headless Claude of headless_test.go")
	}
	os.Exit(runHeadlessHelper(mode))
}

func runHeadlessHelper(mode string) int {
	out := json.NewEncoder(os.Stdout)
	emit := func(v map[string]any) { _ = out.Encode(v) } //nolint:errcheck,errchkjson // a test fake
	switch mode {
	case "linger":
		time.Sleep(time.Hour)
		return 0
	case "flood":
		enc := json.NewEncoder(os.Stdout)
		text := strings.Repeat("z", 400)
		for range floodLines {
			_ = enc.Encode(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant", "content": []any{ //nolint:errcheck,errchkjson // a test fake
				map[string]any{"type": "text", "text": text}}}})
		}
		return 0
	case "orphan":
		child := exec.Command(os.Args[0], "-test.run=^TestHeadlessHelper$") //nolint:noctx // a test fake
		child.Env = append(os.Environ(), headlessHelperEnv+"=linger")
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			return 4
		}
		if err := os.WriteFile(os.Getenv(headlessChildPidEnv), []byte(strconv.Itoa(child.Process.Pid)), 0o600); err != nil {
			_ = child.Process.Kill() //nolint:errcheck // exiting anyway
			return 5
		}
		return 0
	}
	if mode == "repeat" { // a reply, the same again, then gone before the turn's result
		for _, uuid := range []string{"u1", "u2"} {
			emit(map[string]any{"type": "assistant", "uuid": uuid, "local_command_run": map[string]any{"command": "model"},
				"message": map[string]any{"model": "<synthetic>", "role": "assistant", "content": []any{
					map[string]any{"type": "text", "text": "<local-command-stdout>Set model to Sonnet</local-command-stdout>"}}}})
		}
		return 0
	}
	if mode == "fail" {
		fmt.Fprintln(os.Stderr, "starting")
		fmt.Fprintln(os.Stderr, "Error: not logged in")
		return 3
	}
	var queued []string // "queue" and "lazy": prompts not yet run
	turns, interrupted := 0, false
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		var m map[string]any
		if json.Unmarshal(in.Bytes(), &m) != nil {
			continue
		}
		switch m["type"] {
		case "user":
			if mode == "lazy" || mode == "queue" && turns > 0 {
				msg, _ := m["message"].(map[string]any) //nolint:errcheck // a test fake
				queued = append(queued, fmt.Sprint(msg["content"]))
				continue
			}
			turns++
			emit(map[string]any{"type": "system", "subtype": "init", "claude_code_version": "2.1.3", "permissionMode": "default"})
			switch mode {
			case "deaf":
				time.Sleep(time.Hour) // never reads again
			case "ask":
				emit(map[string]any{"type": "control_request", "request_id": "r1", "request": map[string]any{
					"subtype": "can_use_tool", "tool_name": "Bash", "input": map[string]any{"command": "ls"}}})
				continue
			case "hold", "queue", "sore":
				continue // the turn runs until interrupted
			}
			msg, _ := m["message"].(map[string]any) //nolint:errcheck // a test fake
			emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant", "content": []any{
				map[string]any{"type": "text", "text": msg["content"]}}}})
			emit(map[string]any{"type": "result", "subtype": "success", "terminal_reason": "completed"})
		case "control_request": // the interrupt
			interrupted = true
			emit(map[string]any{"type": "result", "subtype": "error_during_execution", "terminal_reason": "aborted_tools"})
		case "control_response":
			data, _ := json.Marshal(m["response"]) //nolint:errcheck,errchkjson // a test fake
			emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant", "content": []any{
				map[string]any{"type": "text", "text": string(data)}}}})
			emit(map[string]any{"type": "result", "subtype": "success", "terminal_reason": "completed"})
		}
	}
	for _, p := range queued { // stdin ended: the queued prompts run
		emit(map[string]any{"type": "system", "subtype": "init", "claude_code_version": "2.1.3", "permissionMode": "default"})
		emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant", "content": []any{
			map[string]any{"type": "text", "text": p}}}})
		emit(map[string]any{"type": "result", "subtype": "success", "terminal_reason": "completed"})
	}
	if mode == "sore" && interrupted {
		return 1
	}
	return 0
}

// outputs collects what a Headless reports.
type outputs struct {
	mu   sync.Mutex
	out  []Output
	seen []OutputKind // every output's kind, in order
	got  chan struct{}
	wait time.Duration // waitFor's bound
}

func newOutputs() *outputs { return &outputs{got: make(chan struct{}, 64), wait: 10 * time.Second} }

func (o *outputs) on(x Output) {
	o.mu.Lock()
	o.out = append(o.out, x)
	o.seen = append(o.seen, x.Kind)
	o.mu.Unlock()
	select {
	case o.got <- struct{}{}:
	default: // a wake is pending already
	}
}

// waitFor waits for an output of kind and returns it.
func (o *outputs) waitFor(t *testing.T, kind OutputKind) Output {
	t.Helper()
	for {
		o.mu.Lock()
		i := slices.IndexFunc(o.out, func(x Output) bool { return x.Kind == kind })
		if i >= 0 {
			x := o.out[i]
			o.out = slices.Delete(o.out, 0, i+1)
			o.mu.Unlock()
			return x
		}
		o.mu.Unlock()
		select {
		case <-o.got:
		case <-time.After(o.wait):
			t.Fatalf("no output of kind %d", kind)
		}
	}
}

func startHelper(t *testing.T, mode string, cfg HeadlessConfig) (*Headless, *outputs) {
	t.Helper()
	t.Setenv(headlessHelperEnv, mode)
	cfg.Bin, cfg.Args = os.Args[0], []string{"-test.run=^TestHeadlessHelper$"}
	o := newOutputs()
	h, err := StartHeadless(cfg, o.on)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Stop(); <-h.Done() }) //nolint:errcheck // it may have exited
	return h, o
}

func TestHeadlessPromptAndAnswers(t *testing.T) {
	h, o := startHelper(t, "echo", HeadlessConfig{})
	if err := h.Send("hello"); err != nil {
		t.Fatal(err)
	}
	if init := o.waitFor(t, OutInit); init.Init.Version != "2.1.3" || init.Init.PermissionMode != "default" {
		t.Fatalf("init = %#v", init.Init)
	}
	if m := o.waitFor(t, OutMessage); m.Message.Blocks[0].Text != "hello" {
		t.Fatalf("message = %#v", m.Message)
	}
	o.waitFor(t, OutResult)

	// Allow gives Claude the tool's input back and adds no rule; Deny says why.
	if err := h.Allow("r1", json.RawMessage(`{"command":"ls"}`)); err != nil {
		t.Fatal(err)
	}
	if m := o.waitFor(t, OutMessage); m.Message.Blocks[0].Text != `{"request_id":"r1","response":{"behavior":"allow","updatedInput":{"command":"ls"}},"subtype":"success"}` {
		t.Fatalf("allow wrote %s", m.Message.Blocks[0].Text)
	}
	if err := h.Deny("r2", ""); err != nil {
		t.Fatal(err)
	}
	if m := o.waitFor(t, OutMessage); m.Message.Blocks[0].Text != `{"request_id":"r2","response":{"behavior":"deny","message":"The user denied this."},"subtype":"success"}` {
		t.Fatalf("deny wrote %s", m.Message.Blocks[0].Text)
	}
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.Stopped() || h.ExitCode() != 0 {
		t.Fatalf("an idle End: stopped %v, exit %d", h.Stopped(), h.ExitCode())
	}
}

// End interrupts a running turn, waits for its result, then closes stdin:
// Claude exits by itself, nothing is stopped.
func TestHeadlessEndInterruptsTheTurn(t *testing.T) {
	h, o := startHelper(t, "hold", HeadlessConfig{})
	if err := h.Send("work"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutInit)
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r := o.waitFor(t, OutResult); r.Result.Reason != "interrupted" {
		t.Fatalf("result = %#v", r.Result)
	}
	if h.Stopped() || h.ExitCode() != 0 {
		t.Fatalf("stopped %v, exit %d", h.Stopped(), h.ExitCode())
	}
	if err := h.Send("late"); !errors.Is(err, ErrInputClosed) {
		t.Fatalf("Send after End = %v, want ErrInputClosed", err)
	}
}

// A prompt typed mid-turn is already Claude's when End comes: End
// interrupts the turn, then stops Claude at its result instead of closing
// stdin, which would let Claude run the queued prompt as a turn of its own
// (in bypass, tools after the user ended). Nothing goes to Claude meanwhile.
func TestHeadlessEndRunsNoQueuedPrompt(t *testing.T) {
	h, o := startHelper(t, "queue", HeadlessConfig{EndWait: 5 * time.Second})
	if err := h.Send("work"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutInit)
	if err := h.Send("queued"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-h.Done()
	if took := time.Since(start); took >= 5*time.Second {
		t.Fatalf("End took %v: it waited for Claude to exit by itself", took)
	}
	assertNoQueuedTurn(t, h, o, 1)
}

// A prompt sent but not yet started when End comes (no turn runs) is not
// left to run either: Claude is stopped at once.
func TestHeadlessEndRunsNoUnstartedPrompt(t *testing.T) {
	h, o := startHelper(t, "lazy", HeadlessConfig{})
	if err := h.Send("queued"); err != nil {
		t.Fatal(err)
	}
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-h.Done()
	assertNoQueuedTurn(t, h, o, 0)
}

// A stop signal sent is not yet one acted on (Claude handles SIGTERM in its
// own time; even SIGKILL leaves a process's other threads running a
// moment): End keeps stdin open until Claude exited, or Claude, seeing its
// input end first, would run the prompt it holds. The Stop here signals
// nothing, so Claude runs until End's Kill: with stdin closed at the Stop,
// the held prompt would run every time.
func TestHeadlessEndKeepsStdinOpenPastTheStop(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		turns int
	}{{"queue", 1}, {"lazy", 0}} {
		t.Run(tc.mode, func(t *testing.T) {
			var stops atomic.Int32
			h, o := startHelper(t, tc.mode, HeadlessConfig{EndWait: 200 * time.Millisecond,
				Stop: func(*os.Process) error { stops.Add(1); return nil }})
			if tc.turns > 0 {
				if err := h.Send("work"); err != nil {
					t.Fatal(err)
				}
				o.waitFor(t, OutInit)
			}
			if err := h.Send("queued"); err != nil {
				t.Fatal(err)
			}
			if err := h.End(t.Context()); err != nil {
				t.Fatal(err)
			}
			<-h.Done()
			if stops.Load() != 1 {
				t.Fatalf("stops %d, want 1", stops.Load())
			}
			assertNoQueuedTurn(t, h, o, tc.turns)
		})
	}
}

// assertNoQueuedTurn checks that the prompt "queued" ran no turn (turns
// started in all, before End), and that Claude was stopped, so its exit is
// ours.
func assertNoQueuedTurn(t *testing.T, h *Headless, o *outputs, turns int) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	inits := 0
	for _, k := range o.seen {
		if k == OutInit {
			inits++
		}
	}
	for _, x := range o.out { // what waitFor didn't take
		if x.Kind == OutMessage && len(x.Message.Blocks) > 0 && x.Message.Blocks[0].Text == "queued" {
			t.Fatalf("the queued prompt ran after End: %v", o.seen)
		}
	}
	if inits != turns {
		t.Fatalf("%d turns started, want %d: %v", inits, turns, o.seen)
	}
	if !h.Stopped() {
		t.Fatal("Claude exited by itself: it was left to drain its input")
	}
}

// A Claude that stops reading is stopped once EndWait passed twice (the
// interrupt's wait, then the exit's), with the Stop hook.
func TestHeadlessEndStopsADeafClaude(t *testing.T) {
	var stops int
	var mu sync.Mutex
	h, o := startHelper(t, "deaf", HeadlessConfig{EndWait: 100 * time.Millisecond, Stop: func(p *os.Process) error {
		mu.Lock()
		stops++
		mu.Unlock()
		return p.Kill()
	}})
	if err := h.Send("work"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutInit)
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-h.Done()
	mu.Lock()
	defer mu.Unlock()
	if stops != 1 || !h.Stopped() {
		t.Fatalf("stops %d, stopped %v", stops, h.Stopped())
	}
}

// A Stop that fails (its signal reached nothing) never leaves Claude
// running: End kills it at once, and says Stop failed.
func TestHeadlessEndKillsWhenStopFails(t *testing.T) {
	stopErr := errors.New("no such process group")
	var kills atomic.Int32
	h, o := startHelper(t, "deaf", HeadlessConfig{EndWait: 100 * time.Millisecond,
		Stop: func(*os.Process) error { return stopErr },
		Kill: func(p *os.Process) error { kills.Add(1); return p.Kill() }})
	if err := h.Send("work"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutInit)
	if err := h.End(t.Context()); !errors.Is(err, stopErr) {
		t.Fatalf("End: %v, want Stop's error", err)
	}
	<-h.Done()
	if kills.Load() != 1 {
		t.Fatalf("kills %d, want 1", kills.Load())
	}
}

func TestHeadlessExitKeepsTheLastStderrLine(t *testing.T) {
	h, _ := startHelper(t, "fail", HeadlessConfig{})
	<-h.Done()
	if err := h.End(t.Context()); err != nil { // after the exit: it stays Claude's own
		t.Fatal(err)
	}
	if h.ExitCode() != 3 || h.LastStderr() != "Error: not logged in" || h.Stopped() || h.Ended() {
		t.Fatalf("exit %d, last %q, stopped %v, ended %v", h.ExitCode(), h.LastStderr(), h.Stopped(), h.Ended())
	}
}

// A turn the user interrupted, then End: Claude exits by itself at its
// input's end, but with status 1 (as Claude 2.1.337 does after an
// interrupt). That exit is End's doing, never a crash: Ended says so.
func TestHeadlessEndAfterAnInterruptIsOurs(t *testing.T) {
	h, o := startHelper(t, "sore", HeadlessConfig{})
	if err := h.Send("work"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutInit)
	if err := h.Interrupt(); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutResult)
	if h.Ended() {
		t.Fatal("Ended before End")
	}
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.ExitCode() != 1 || h.Stopped() || !h.Ended() {
		t.Fatalf("exit %d, stopped %v, ended %v", h.ExitCode(), h.Stopped(), h.Ended())
	}
}

// Lines are bounded: a longer one comes cut (and parses as nothing), the
// next line whole; the reader reads everything.
func TestReadLinesBounded(t *testing.T) {
	t.Parallel()
	input := strings.Repeat("x", 100) + "\n" + "ok\r\n" + "tail"
	type got struct {
		text string
		cut  bool
	}
	var lines []got
	readLines(strings.NewReader(input), 10, func(b []byte, cut bool) { lines = append(lines, got{string(b), cut}) })
	want := []got{{strings.Repeat("x", 10), true}, {"ok", false}, {"tail", false}}
	if !slices.Equal(lines, want) {
		t.Fatalf("lines = %+v, want %+v", lines, want)
	}
}

// A reply held as a repeat is still said when Claude's output ends before
// the turn's result.
func TestHeadlessSaysAHeldReplyAtTheEnd(t *testing.T) {
	h, o := startHelper(t, "repeat", HeadlessConfig{})
	<-h.Done()
	o.mu.Lock()
	defer o.mu.Unlock()
	if want := []OutputKind{OutLocal, OutLocal}; !slices.Equal(o.seen, want) {
		t.Fatalf("outputs %v, want %v", o.seen, want)
	}
}

func TestHeadlessOversizedLineIsDropped(t *testing.T) {
	h, o := startHelper(t, "echo", HeadlessConfig{MaxLine: 200})
	if err := h.Send(strings.Repeat("y", 500)); err != nil { // its echo is over 200 bytes
		t.Fatal(err)
	}
	o.waitFor(t, OutResult)
	o.mu.Lock()
	defer o.mu.Unlock()
	if want := []OutputKind{OutInit, OutResult}; !slices.Equal(o.seen, want) {
		t.Fatalf("outputs %v, want %v (the oversized message dropped)", o.seen, want)
	}
}

// A grandchild that keeps Claude's stdout open must not keep Done from
// closing: the output drain is bounded.
func TestHeadlessDoneDespiteAGrandchildHoldingStdout(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	t.Setenv(headlessChildPidEnv, pidFile)
	t.Cleanup(func() {
		if b, err := os.ReadFile(pidFile); err == nil {
			if pid, err := strconv.Atoi(string(b)); err == nil {
				if p, err := os.FindProcess(pid); err == nil {
					_ = p.Kill() //nolint:errcheck // it may have exited
				}
			}
		}
	})
	h, _ := startHelper(t, "orphan", HeadlessConfig{DrainWait: 200 * time.Millisecond})
	select {
	case <-h.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("Done did not close: the grandchild holds stdout")
	}
	if h.ExitCode() != 0 {
		t.Fatalf("exit %d", h.ExitCode())
	}
}

// What Claude wrote before it exited is all delivered, however slow the
// consumer: the drain closes the pipes only once reading stalled.
func TestHeadlessSlowConsumerLosesNothing(t *testing.T) {
	var mu sync.Mutex
	var got int
	h, err := startSlow(t, HeadlessConfig{DrainWait: 300 * time.Millisecond}, func(x Output) {
		time.Sleep(2 * time.Millisecond) // the consumer's own pace, not a sync wait
		if x.Kind == OutMessage {
			mu.Lock()
			got++
			mu.Unlock()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	<-h.Done()
	mu.Lock()
	defer mu.Unlock()
	if got != floodLines {
		t.Fatalf("%d of %d messages arrived", got, floodLines)
	}
}

func startSlow(t *testing.T, cfg HeadlessConfig, on func(Output)) (*Headless, error) {
	t.Helper()
	t.Setenv(headlessHelperEnv, "flood")
	cfg.Bin, cfg.Args = os.Args[0], []string{"-test.run=^TestHeadlessHelper$"}
	h, err := StartHeadless(cfg, on)
	if err == nil {
		t.Cleanup(func() { _ = h.Stop(); <-h.Done() }) //nolint:errcheck // it may have exited
	}
	return h, err
}
