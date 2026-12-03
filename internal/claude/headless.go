package claude

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

// MinConsoleVersion is the oldest Claude Code the console drives: the
// spike's (2026-12-01), until agent_id, the task_* events,
// local_command_outcome, terminal_slash_commands and mid-turn joining are
// dated in Claude's changelog.
const MinConsoleVersion = "2.1.333"

// headlessFlags drive Claude through stdin and stdout: stream-JSON both
// ways, permission requests as control requests. (Open question 1: --permission-prompts host if it
// behaves the same.)
var headlessFlags = []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
	"--permission-prompt-tool", "stdio"}

// HeadlessArgs is claude's command line for the console: the driver's
// flags, the session (new with --session-id, or --resume), then the
// user's own arguments, which the caller has checked.
func HeadlessArgs(sessionID string, resume bool, user []string) []string {
	args := append([]string(nil), headlessFlags...)
	if resume {
		args = append(args, "--resume", sessionID)
	} else {
		args = append(args, "--session-id", sessionID)
	}
	return append(args, user...)
}

// Version runs `bin --version` and returns its version ("2.1.333").
func Version(ctx context.Context, bin string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, "--version").Output()
	if err != nil {
		return "", fmt.Errorf("%s --version: %w", bin, err)
	}
	v := parseVersion(string(out))
	if v == "" {
		return "", fmt.Errorf("%s --version printed no version", bin)
	}
	return v, nil
}

func parseVersion(out string) string {
	fields := strings.Fields(out)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// VersionAtLeast compares dotted numeric versions; anything unreadable is
// too old.
func VersionAtLeast(v, minimum string) bool {
	a, b := strings.Split(v, "."), strings.Split(minimum, ".")
	for i := range b {
		if i >= len(a) {
			return false
		}
		x, err1 := strconv.Atoi(a[i])
		y, err2 := strconv.Atoi(b[i])
		if err1 != nil || err2 != nil {
			return false
		}
		if x != y {
			return x > y
		}
	}
	return true
}

// HeadlessConfig is the console's Claude process.
type HeadlessConfig struct {
	Bin  string
	Args []string // HeadlessArgs
	Dir  string
	Env  []string // over this process's
	// Start starts cmd and returns its Wait's result once it exits; nil is
	// cmd.Start then cmd.Wait. The console passes agentrun.StartAgent: its
	// own process group, and in PR 2 Pdeathsig or a job object.
	Start func(cmd *exec.Cmd) (<-chan error, error)
	// Stop stops the process and what it started; nil is Process.Kill.
	Stop func(p *os.Process) error
	// Kill kills them when Stop was not enough; nil is Process.Kill.
	Kill func(p *os.Process) error
	// Nudge gets a value (without blocking) for every stdout line: the
	// transcript follower rereads at once.
	Nudge chan<- struct{}
}

// Headless is Claude run with stream-JSON on stdin and stdout.
type Headless struct {
	cfg   HeadlessConfig
	cmd   *exec.Cmd
	stdin io.WriteCloser
	// writing is held by the write in progress: one at a time, and a
	// writer waiting for its turn gives up when the input closes or its
	// context ends. Closing the input never waits for it: a write blocked
	// on a Claude that stopped reading fails instead.
	writing   chan struct{}
	closed    chan struct{} // closed with the input
	closeOnce sync.Once
	stopped   atomic.Bool // Stop (or End's kill) was sent: an exit by signal is ours
	done      chan struct{}
	err       error
	turnMu    sync.Mutex
	running   bool          // a turn is open: init seen, result not yet
	ended     chan struct{} // closed at the running turn's result
	lastMu    sync.Mutex
	last      string
	nextID    atomic.Int64
}

// StartHeadless starts Claude; on gets every Output in order, from one
// goroutine, until stdout ends.
func StartHeadless(cfg HeadlessConfig, on func(Output)) (*Headless, error) {
	cmd := exec.Command(cfg.Bin, cfg.Args...) //nolint:gosec,noctx // the user's claude; it ends through End or Stop
	cmd.Dir = cfg.Dir
	if len(cfg.Env) > 0 {
		cmd.Env = append(os.Environ(), cfg.Env...)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("claude's stdin: %w", err)
	}
	// Plain pipes, not StdoutPipe: Wait (run by Start's caller, maybe on
	// a locked thread) must not close them before they are read to the end.
	stdout, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("claude's stdout: %w", err)
	}
	stderr, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdout.Close()
		_ = stdoutW.Close()
		return nil, fmt.Errorf("claude's stderr: %w", err)
	}
	cmd.Stdout, cmd.Stderr = stdoutW, stderrW
	h := &Headless{cfg: cfg, cmd: cmd, stdin: stdin, writing: make(chan struct{}, 1), closed: make(chan struct{}), done: make(chan struct{})}
	start := cfg.Start
	if start == nil {
		start = func(c *exec.Cmd) (<-chan error, error) {
			if err := c.Start(); err != nil {
				return nil, err //nolint:wrapcheck // wrapped below
			}
			ch := make(chan error, 1)
			go func() { ch <- c.Wait() }()
			return ch, nil
		}
	}
	var output sync.WaitGroup
	output.Add(2)
	go func() { defer output.Done(); h.readStdout(stdout, on) }()
	go func() { defer output.Done(); h.readStderr(stderr) }()
	exited, err := start(cmd)
	_ = stdoutW.Close() // Claude holds its own copies now
	_ = stderrW.Close()
	if err != nil {
		return nil, fmt.Errorf("start claude: %w", err)
	}
	go func() {
		err := <-exited
		output.Wait()
		h.err = err
		close(h.done)
	}()
	return h, nil
}

func (h *Headless) readStdout(r io.Reader, on func(Output)) {
	var reader streamReader
	readLines(r, maxStdoutLine, func(line []byte, cut bool) {
		if h.cfg.Nudge != nil {
			select {
			case h.cfg.Nudge <- struct{}{}:
			default:
			}
		}
		if cut {
			return // a part of a JSON line parses as nothing
		}
		for _, o := range reader.parse(line) {
			h.track(o)
			on(o)
		}
	})
}

// The longest lines kept whole; tests shorten them.
var (
	maxStdoutLine = 64 << 20
	maxStderrLine = 4 << 10
)

// readLines calls line with each of r's lines, without its line ending,
// until r ends: a line longer than limit comes as its first limit bytes,
// cut true, the rest read and dropped. It reads r to its end whatever the
// lines, so Claude never blocks writing to a pipe no one reads.
func readLines(r io.Reader, limit int, line func(b []byte, cut bool)) {
	br := bufio.NewReaderSize(r, 64<<10)
	var buf []byte
	cut := false
	for {
		chunk, err := br.ReadSlice('\n')
		if room := limit - len(buf); len(chunk) > room {
			buf, cut = append(buf, chunk[:max(room, 0)]...), true
		} else {
			buf = append(buf, chunk...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue // the line goes on
		}
		if err == nil || len(buf) > 0 {
			line(bytes.TrimSuffix(bytes.TrimSuffix(buf, []byte("\n")), []byte("\r")), cut)
		}
		if err != nil {
			return // io.EOF, or the pipe closed
		}
		buf, cut = buf[:0], false
	}
}

// track keeps whether a turn is open, for End.
func (h *Headless) track(o Output) {
	h.turnMu.Lock()
	defer h.turnMu.Unlock()
	switch o.Kind {
	case OutInit:
		if !h.running {
			h.running, h.ended = true, make(chan struct{})
		}
	case OutResult:
		if h.running {
			h.running = false
			close(h.ended)
		}
	case OutMessage, OutPermission, OutTasks, OutLocal, OutSubagents: // the turn goes on
	}
}

func (h *Headless) readStderr(r io.Reader) {
	readLines(r, maxStderrLine, func(b []byte, _ bool) {
		if s := strings.TrimSpace(string(b)); s != "" {
			h.lastMu.Lock()
			h.last = cut(s, maxStderrLine)
			h.lastMu.Unlock()
		}
	})
}

func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// errInputClosed is a write after End closed Claude's input.
var errInputClosed = errors.New("claude's input is closed")

func (h *Headless) write(ctx context.Context, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode for claude: %w", err)
	}
	select {
	case h.writing <- struct{}{}:
	case <-h.closed:
		return errInputClosed
	case <-ctx.Done():
		return fmt.Errorf("write to claude: %w", ctx.Err())
	}
	defer func() { <-h.writing }()
	if _, err := h.stdin.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("write to claude: %w", err)
	}
	return nil
}

// closeInput closes Claude's stdin, at once: a write blocked on it fails.
func (h *Headless) closeInput() {
	h.closeOnce.Do(func() {
		close(h.closed)
		_ = h.stdin.Close() // Claude may be gone
	})
}

// Send writes a prompt as the user typed it.
func (h *Headless) Send(text string) error {
	return h.write(context.Background(), map[string]any{keyType: roleUser, "message": map[string]any{"role": roleUser, "content": text}})
}

// Interrupt asks Claude to stop the running turn.
func (h *Headless) Interrupt() error { return h.interrupt(context.Background()) }

func (h *Headless) interrupt(ctx context.Context) error {
	return h.write(ctx, map[string]any{keyType: "control_request", "request_id": fmt.Sprintf("int-%d", h.nextID.Add(1)),
		"request": map[string]any{"subtype": "interrupt"}})
}

// Allow answers permission request id: run the tool with its input as
// asked. It never adds rules (passive towards Claude's settings).
func (h *Headless) Allow(id string, input json.RawMessage) error {
	if len(input) == 0 {
		input = json.RawMessage(`{}`)
	}
	return h.answer(id, map[string]any{"behavior": "allow", "updatedInput": input})
}

// Deny answers permission request id with message for Claude.
func (h *Headless) Deny(id, message string) error {
	if message == "" {
		message = "The user denied this."
	}
	return h.answer(id, map[string]any{"behavior": "deny", "message": message})
}

func (h *Headless) answer(id string, response map[string]any) error {
	return h.write(context.Background(), map[string]any{keyType: "control_response", "response": map[string]any{
		"subtype": "success", "request_id": id, "response": response}})
}

// The stream-JSON keys and values the driver writes.
const (
	keyType  = "type"
	roleUser = "user"
)

// endWait bounds each wait of End; tests shorten it.
var endWait = 10 * time.Second

// End ends the session as the spike found works: an interrupt and its
// result if a turn runs, then stdin closed, then Stop if Claude is still
// running after endWait. Each step is bounded: a write that blocks (Claude
// stopped reading) delays it by endWait at most, and closing stdin fails
// that write.
func (h *Headless) End(ctx context.Context) error {
	h.turnMu.Lock()
	running, ended := h.running, h.ended
	h.turnMu.Unlock()
	if running {
		ictx, cancel := context.WithTimeout(ctx, endWait)
		err := h.interrupt(ictx)
		if err == nil {
			select {
			case <-ended:
			case <-h.done:
			case <-ictx.Done():
			}
		}
		cancel()
	}
	h.closeInput()
	select {
	case <-h.done:
		return nil
	case <-time.After(endWait):
	case <-ctx.Done():
	}
	if err := h.Stop(); err != nil {
		return err
	}
	select {
	case <-h.done:
		return nil
	case <-time.After(endWait): // it ignored the stop: kill it
	}
	if h.cfg.Kill != nil {
		return h.cfg.Kill(h.cmd.Process)
	}
	return h.cmd.Process.Kill() //nolint:wrapcheck // the caller says what stopped
}

// Stop stops Claude now (HeadlessConfig.Stop).
func (h *Headless) Stop() error {
	select {
	case <-h.done:
		return nil
	default:
	}
	h.stopped.Store(true)
	if h.cfg.Stop != nil {
		return h.cfg.Stop(h.cmd.Process)
	}
	return h.cmd.Process.Kill() //nolint:wrapcheck // the caller says what stopped
}

func (h *Headless) Done() <-chan struct{} { return h.done }

// Stopped is whether Claude was stopped (Stop, or End stopping it): its
// exit then says nothing about Claude itself.
func (h *Headless) Stopped() bool { return h.stopped.Load() }

// Err is Wait's error once Done.
func (h *Headless) Err() error { <-h.done; return h.err }

// ExitCode is Claude's exit status once Done (128+N when signal N).
func (h *Headless) ExitCode() int {
	<-h.done
	var exit *exec.ExitError
	if !errors.As(h.err, &exit) {
		return 0
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return exit.ExitCode()
}

// LastStderr is stderr's last non-empty line, raw: the caller redacts it.
func (h *Headless) LastStderr() string {
	h.lastMu.Lock()
	defer h.lastMu.Unlock()
	return h.last
}
