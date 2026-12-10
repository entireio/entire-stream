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
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

// HeadlessConfig is the console's Claude process.
type HeadlessConfig struct {
	Bin  string
	Args []string // HeadlessArgs
	Dir  string
	// Start starts cmd and returns its Wait's result once it exits; nil is
	// cmd.Start then cmd.Wait. The console passes its own: a process group
	// of Claude's own, and what ends it with the host.
	Start func(cmd *exec.Cmd) (<-chan error, error)
	// Stop stops the process and what it started; nil is Process.Kill.
	Stop func(p *os.Process) error
	// Kill kills them when Stop was not enough; nil is Process.Kill.
	Kill func(p *os.Process) error
	// EndWait bounds each wait of End; zero means 10 s.
	EndWait time.Duration
	// DrainWait is how long after Claude exited its output may make no
	// progress (no read, no callback running) before the read ends are
	// closed, because a child that inherited the pipes holds them open;
	// zero means 2 s. A slow consumer of what Claude already wrote never
	// trips it. On Windows closing a pipe handle does not end a blocked
	// synchronous ReadFile, so this bound holds on Unix only.
	DrainWait time.Duration
	// DrainCap is the hard cap on that wait, for a child that keeps
	// writing; zero means 30 s. A consumer still behind when it fires
	// loses what it has not read.
	DrainCap time.Duration
	// MaxLine is the longest stdout line kept whole; zero means 64 MiB. A
	// longer one is read to its end and dropped.
	MaxLine int
}

// The defaults of HeadlessConfig.
const (
	defaultEndWait   = 10 * time.Second
	defaultDrainWait = 2 * time.Second
	defaultDrainCap  = 30 * time.Second
	defaultMaxLine   = 64 << 20
	maxStderrLine    = 4 << 10
)

// Headless is Claude run with stream-JSON on stdin and stdout.
type Headless struct {
	cfg   HeadlessConfig
	cmd   *exec.Cmd
	stdin io.WriteCloser
	// writing is held by the write in progress: one at a time, and a writer
	// waiting for its turn gives up when writes are refused or its context
	// ends. Closing the input never waits for it: a write blocked on a
	// Claude that stopped reading fails instead.
	writing    chan struct{}
	closed     chan struct{} // closed once writes are refused: with the input, or at Stop
	refuseOnce sync.Once
	closeOnce  sync.Once
	// ending is closed as End begins: from then on only End's interrupt
	// goes to Claude, and restarted is closed if a turn starts all the same.
	ending      chan struct{}
	endOnce     sync.Once
	restarted   chan struct{}
	restartOnce sync.Once
	sent        atomic.Int64 // prompts written (or being written)
	stopped     atomic.Bool  // Stop (or End's kill) was sent: an exit by signal is ours
	endedFirst  atomic.Bool  // End began before Claude exited: its exit is End's doing
	done        chan struct{}
	err         error
	turnMu      sync.Mutex
	running     bool          // a turn is open: init seen, result not yet
	ended       chan struct{} // closed at the running turn's result
	started     int64         // turns started (inits seen)
	lastMu      sync.Mutex
	last        string
	nextID      atomic.Int64
	// the drain after exit: read progress, readers in a callback, and the
	// read ends to close when reading stalled
	progress   atomic.Int64
	busy       atomic.Int32
	outR, errR *os.File
}

// StartHeadless starts Claude; on gets every Output in order, from one
// goroutine, until stdout ends.
func StartHeadless(cfg HeadlessConfig, on func(Output)) (*Headless, error) {
	if cfg.EndWait <= 0 {
		cfg.EndWait = defaultEndWait
	}
	if cfg.DrainWait <= 0 {
		cfg.DrainWait = defaultDrainWait
	}
	if cfg.DrainCap <= 0 {
		cfg.DrainCap = defaultDrainCap
	}
	if cfg.MaxLine <= 0 {
		cfg.MaxLine = defaultMaxLine
	}
	cmd := exec.Command(cfg.Bin, cfg.Args...) //nolint:gosec,noctx // the user's claude; it ends through End or Stop
	cmd.Dir = cfg.Dir
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("claude's stdin: %w", err)
	}
	// Plain pipes, not StdoutPipe: Wait (run by Start's caller, maybe on a
	// locked thread) must not close them before they are read to the end.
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
	h := &Headless{outR: stdout, errR: stderr, cfg: cfg, cmd: cmd, stdin: stdin, writing: make(chan struct{}, 1), closed: make(chan struct{}),
		ending: make(chan struct{}), restarted: make(chan struct{}), done: make(chan struct{})}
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
		output.Wait() // the closes above end both readers
		_ = stdin.Close()
		return nil, fmt.Errorf("start claude: %w", err)
	}
	go func() {
		err := <-exited
		select { // before the drain: an exit that came first stays Claude's own
		case <-h.ending:
			h.endedFirst.Store(true)
		default:
		}
		// Claude is gone: its stdin closes now if Stop left it open, and a
		// write blocked on a pipe a descendant holds fails.
		h.closeInput()
		// A child that inherited the pipes can hold them open after Claude
		// exited: read them for DrainWait, then close the read ends.
		drained := make(chan struct{})
		go func() { output.Wait(); close(drained) }()
		h.drain(drained)
		h.err = err
		close(h.done)
	}()
	return h, nil
}

func (h *Headless) readStdout(r io.Reader, on func(Output)) {
	defer r.(io.Closer).Close() //nolint:errcheck,forcetypeassert // our own *os.File
	var reader streamReader
	readLines(progressReader{r, h}, h.cfg.MaxLine, func(line []byte, cut bool) {
		if cut {
			return // a part of a JSON line parses as nothing
		}
		h.callback(func() {
			for _, o := range reader.parse(line) {
				h.track(o)
				on(o)
			}
		})
	})
	h.callback(func() { // replies held for a turn whose result never came
		for _, o := range reader.flush() {
			h.track(o)
			on(o)
		}
	})
}

// drain waits for the readers to finish. Once DrainWait passes with no
// progress while neither reader is in its callback, both are blocked in Read
// on a pipe a descendant holds: the read ends are closed. DrainCap bounds the
// whole wait.
func (h *Headless) drain(drained <-chan struct{}) {
	tick := time.NewTicker(h.cfg.DrainWait)
	defer tick.Stop()
	hard := time.NewTimer(h.cfg.DrainCap)
	defer hard.Stop()
	last := h.progress.Load()
	for {
		select {
		case <-drained:
			return
		case <-tick.C:
			if p := h.progress.Load(); p != last || h.busy.Load() > 0 {
				last = p
				continue
			}
		case <-hard.C:
		}
		_ = h.outR.Close() // ends the pending reads
		_ = h.errR.Close()
		<-drained
		return
	}
}

// progressReader counts reads that returned data.
type progressReader struct {
	r io.Reader
	h *Headless
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.h.progress.Add(1)
	}
	return n, err //nolint:wrapcheck // the pipe's own
}

// callback runs f as a reader's callback: progress before and after, busy
// meanwhile.
func (h *Headless) callback(f func()) {
	h.busy.Add(1)
	h.progress.Add(1)
	f()
	h.progress.Add(1)
	h.busy.Add(-1)
}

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

// track keeps whether a turn is open and how many started, for End.
func (h *Headless) track(o Output) {
	h.turnMu.Lock()
	defer h.turnMu.Unlock()
	switch o.Kind {
	case OutInit:
		h.started++
		select {
		case <-h.ending: // a turn started once End began: End stops Claude
			h.restartOnce.Do(func() { close(h.restarted) })
		default:
		}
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
	defer r.(io.Closer).Close() //nolint:errcheck,forcetypeassert // our own *os.File
	readLines(progressReader{r, h}, maxStderrLine, func(b []byte, _ bool) {
		if s := strings.TrimSpace(string(b)); s != "" {
			h.lastMu.Lock()
			h.last = cutText(s, maxStderrLine)
			h.lastMu.Unlock()
		}
	})
}

func cutText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// ErrInputClosed is a write after End began or closed Claude's input.
var ErrInputClosed = errors.New("claude's input is closed")

// write writes v to Claude. Once End began only its interrupt (ending
// true) is written: a prompt or an answer would let Claude start a turn or
// run a tool after the user ended.
func (h *Headless) write(ctx context.Context, v any, ending bool) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode for claude: %w", err)
	}
	refused := h.ending
	if ending {
		refused = nil // never ready
	}
	select {
	case h.writing <- struct{}{}:
	case <-h.closed:
		return ErrInputClosed
	case <-refused:
		return ErrInputClosed
	case <-ctx.Done():
		return fmt.Errorf("write to claude: %w", ctx.Err())
	}
	defer func() { <-h.writing }()
	select {
	case <-h.closed: // closed while this write waited its turn
		return ErrInputClosed
	case <-refused: // End began meanwhile
		return ErrInputClosed
	default:
	}
	if _, err := h.stdin.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("write to claude: %w", err)
	}
	return nil
}

// refuse refuses every write from now on, one waiting its turn too;
// Claude's stdin stays open.
func (h *Headless) refuse() { h.refuseOnce.Do(func() { close(h.closed) }) }

// closeInput closes Claude's stdin, at once: a write blocked on it fails.
func (h *Headless) closeInput() {
	h.refuse()
	h.closeOnce.Do(func() { _ = h.stdin.Close() }) // Claude may be gone
}

// Send writes a prompt as the user typed it (a slash command too: Claude
// runs it, or says it isn't available headless).
func (h *Headless) Send(text string) error {
	h.sent.Add(1) // before the write: End, seeing it, counts it as waiting
	err := h.write(context.Background(), map[string]any{keyType: roleUser, "message": map[string]any{"role": roleUser, "content": text}}, false)
	if err != nil {
		h.sent.Add(-1)
	}
	return err
}

// Interrupt asks Claude to stop the running turn.
func (h *Headless) Interrupt() error { return h.interrupt(context.Background()) }

func (h *Headless) interrupt(ctx context.Context) error {
	return h.write(ctx, map[string]any{keyType: "control_request", "request_id": fmt.Sprintf("int-%d", h.nextID.Add(1)),
		"request": map[string]any{"subtype": "interrupt"}}, true)
}

// Allow answers permission request id: run the tool with its input as
// asked. It never adds a rule (nothing is written to Claude's settings).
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
		"subtype": "success", "request_id": id, "response": response}}, false)
}

// End ends the session, and Claude starts no turn from then on: no prompt
// or answer is written any more; an interrupt and its result if a turn
// runs; then, when Claude has a prompt it was sent but started no turn for
// (typed mid-turn, Claude holds it and would run it next, even past the
// end of its input), Stop at once, stdin left open until Claude exited;
// otherwise stdin closed, and Stop if Claude still runs after EndWait or
// starts a turn all the same; then Kill after EndWait more. Each step is
// bounded: a write that blocks (Claude stopped reading) delays it by
// EndWait at most, and closing stdin (or Claude's exit) fails that write. ctx cuts the waits short (straight to Stop). A Stop that
// fails goes straight to Kill; End then returns Stop's error with Kill's.
func (h *Headless) End(ctx context.Context) error {
	h.turnMu.Lock() // with track: a turn started from here on is a restart
	h.endOnce.Do(func() { close(h.ending) })
	running, ended := h.running, h.ended
	waiting := h.sent.Load() > h.started // a prompt Claude holds: never let it run
	h.turnMu.Unlock()
	wait := h.cfg.EndWait
	if running {
		ictx, cancel := context.WithTimeout(ctx, wait)
		if h.interrupt(ictx) == nil {
			select {
			case <-ended:
			case <-h.done:
			case <-h.restarted:
			case <-ictx.Done():
			}
		}
		cancel()
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	if !waiting {
		h.closeInput()
		select {
		case <-h.done:
			return nil
		case <-h.restarted: // a turn started after all: stop it at once
		case <-t.C:
		case <-ctx.Done():
		}
	}
	stopErr := h.Stop()
	if stopErr == nil {
		t.Reset(wait)
		select {
		case <-h.done:
			return nil
		case <-t.C: // it ignored the stop: kill it
		}
	} // a stop that failed may have reached nothing: kill it at once
	select { // it may have exited just now: never signal a reaped process or group
	case <-h.done:
		return stopErr
	default:
	}
	return errors.Join(stopErr, h.kill(h.cfg.Kill))
}

// Stop stops Claude now (HeadlessConfig.Stop).
func (h *Headless) Stop() error {
	select {
	case <-h.done:
		return nil
	default:
	}
	h.stopped.Store(true)
	// No write from now on, but stdin closes only once Claude exited: a
	// signal sent is not yet one acted on (SIGTERM is Claude's to handle,
	// and even SIGKILL leaves a process's other threads running a moment),
	// and an end of input Claude saw first would start a turn for a prompt
	// it holds.
	h.refuse()
	return h.kill(h.cfg.Stop)
}

// kill sends Claude stop (nil: Process.Kill); a Claude that exited
// meanwhile is no error.
func (h *Headless) kill(stop func(*os.Process) error) error {
	if stop == nil {
		stop = (*os.Process).Kill
	}
	err := stop(h.cmd.Process)
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

// Done is closed once Claude exited and its output was read to the end.
func (h *Headless) Done() <-chan struct{} { return h.done }

// Stopped is whether Claude was stopped (Stop, or End stopping it): its
// exit then says nothing about Claude itself.
func (h *Headless) Stopped() bool { return h.stopped.Load() }

// Ended is whether Claude exited after End began: its exit is then End's
// doing (the interrupt, the end of its input, a signal), whatever its
// status. Claude 2.1.337 exits 1 at its input's end after an interrupted
// turn: that is no crash.
func (h *Headless) Ended() bool { return h.endedFirst.Load() }

// Err is Wait's error once Done.
func (h *Headless) Err() error { <-h.done; return h.err }

// ExitCode is Claude's exit status once Done (128+N when signal N).
func (h *Headless) ExitCode() int {
	<-h.done
	var exit *exec.ExitError
	if !errors.As(h.err, &exit) {
		if h.err != nil {
			return 1
		}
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
