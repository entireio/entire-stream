package console

// The console's session host is a process of its own: the command starts
// it (this binary again, with the same arguments), reads its handshake on
// the host's stdout and attaches the terminal to its socket.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// The host process's environment: the session it runs, and whether it
// resumes it.
const (
	hostEnv       = "ENTIRE_STREAM_CONSOLE_HOST"
	hostResumeEnv = "ENTIRE_STREAM_CONSOLE_RESUME"
)

// The command's waits on its host: for the handshake (a crash takeover
// waits up to 45 s for entire-api to mark the old host offline), and for a
// host it ends to exit.
const (
	hostStartWait = 90 * time.Second
	hostEndWait   = 5 * time.Second
	// hostFinishWait bounds the wait for a host whose session ended: the
	// transcript's last lines and close, the last calls to entire-api.
	hostFinishWait = 30 * time.Second
)

// The handshake lines the host writes on its stdout.
const (
	hsReady  = "ready "  // the socket; the handshake ends
	hsFailed = "failed " // a refusal before the agent started (a Failure, as JSON); the handshake ends
	hsError  = "error "  // any other error before it started; the handshake ends
	hsNotice = "notice " // a line for the terminal while it waits
)

// StartNotice is what the terminal says once, when the console starts; the
// host says the page can also control the session the first time it can:
// its poll of the page's commands works and the mode lets the page act
// (noticeWebControl).
const StartNotice = "This session's page on entire.com shows it live. `/exit` ends it."

// IsHost reports whether this process is a console host, its session and
// whether it resumes it. It takes both out of the environment once read:
// they are the host's, not the agent's it starts.
func IsHost() (id string, resume, ok bool) {
	id, ok = os.LookupEnv(hostEnv)
	resume = os.Getenv(hostResumeEnv) == "1"
	_ = os.Unsetenv(hostEnv) // unsetting a name can't fail
	_ = os.Unsetenv(hostResumeEnv)
	return id, resume, ok
}

// StartConfig is the host StartHost starts.
type StartConfig struct {
	Repo, Program, SessionID string
	Resume                   bool
	// Args are this command's arguments as given (the agent's name first:
	// claude --console -- --model haiku), which the host runs again.
	Args []string
	// Notices gets the host's lines while it gets ready.
	Notices io.Writer
}

// StartedHost is a session host StartHost started, which this terminal has
// yet to attach to. Until it has, an interrupt or the end of StartHost's
// context ends the host: nobody saw its session, and the host, in a
// session of its own, would run on hidden.
type StartedHost struct {
	program string
	session string
	socket  string
	logPath string // the session's log, the host's stderr
	cmd     *exec.Cmd
	start   *os.File // the host's stdin: closed ends it, until attachedByte was written
	exited  <-chan struct{}
	ctx     context.Context // StartHost's, ended by an interrupt too
	stop    context.CancelFunc
}

// StartHost starts session c.SessionID's host and waits for its handshake:
// the host to attach to, or a refusal for the caller to print. The host's
// stderr goes to the session's log.
func StartHost(ctx context.Context, c StartConfig) (*StartedHost, *Failure, error) {
	logPath, err := agentrun.RunLog(c.Repo, c.Program, c.SessionID)
	if err != nil {
		return nil, nil, err
	}
	if logPath == "" { // RunLog names no log for an id it doesn't take
		return nil, nil, fmt.Errorf("%q is not a valid session id", c.SessionID)
	}
	logFile, err := openLog(logPath)
	if err != nil {
		return nil, nil, fmt.Errorf("the session host's log: %w", err)
	}
	defer logFile.Close()
	// From the host's start until the terminal attached, an interrupt is
	// this command's: it ends the host too.
	sigCtx, stop := signal.NotifyContext(ctx, append([]os.Signal{os.Interrupt}, hostSignals...)...)
	started := false
	defer func() {
		if !started {
			stop()
		}
	}()
	self, err := os.Executable()
	if err != nil {
		return nil, nil, fmt.Errorf("find this program: %w", err)
	}
	// A plain pipe, not StdoutPipe: Wait, which runs as soon as the host
	// started (to reap it whenever it ends), would close StdoutPipe's read
	// end, maybe before the handshake was read.
	out, outW, err := os.Pipe()
	if err != nil {
		return nil, nil, fmt.Errorf("the session host's handshake: %w", err)
	}
	// The host's stdin is a pipe only this command writes: closed before
	// the terminal attached, it ends the host as a signal would (the one
	// way to ask a Windows process to end; a killed command ends its host
	// too, as nobody saw it).
	inR, inW, err := os.Pipe()
	if err != nil {
		_ = out.Close()
		_ = outW.Close()
		return nil, nil, fmt.Errorf("the session host's stdin: %w", err)
	}
	defer func() {
		if !started {
			_ = inW.Close() // the host, if one started, ends
		}
	}()
	cmd, err := startDetached(func() *exec.Cmd {
		cmd := exec.Command(self, c.Args...) //nolint:gosec,noctx // ourselves; it outlives this command on purpose
		cmd.Env = append(cmd.Environ(), hostEnv+"="+c.SessionID)
		if c.Resume {
			cmd.Env = append(cmd.Env, hostResumeEnv+"=1")
		}
		cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, logFile
		return cmd
	})
	_ = outW.Close() // the host holds its own copies
	_ = inR.Close()
	if err != nil {
		_ = out.Close()
		_ = inW.Close()
		return nil, nil, fmt.Errorf("start the session host: %w", err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }() //nolint:errcheck // it outlives us; reaped if it ends first
	lines := make(chan string)
	go func() {
		defer out.Close()
		defer close(lines)
		br := bufio.NewReader(out)
		for {
			s, err := br.ReadString('\n')
			if s = strings.TrimSpace(s); s != "" {
				lines <- s
			}
			if err != nil {
				return
			}
		}
	}()
	h := &StartedHost{program: c.Program, session: c.SessionID, logPath: logPath, cmd: cmd, start: inW, exited: exited, ctx: sigCtx, stop: stop}
	timeout := time.NewTimer(hostStartWait)
	defer timeout.Stop()
	for {
		select {
		case s, ok := <-lines:
			if !ok {
				return nil, nil, fmt.Errorf("the session host did not start: %s (the log: %s)", lastLine(logPath), logPath)
			}
			socket, f, end, err := handshakeLine(s, c.Notices)
			switch {
			case !end:
			case f != nil || err != nil:
				return nil, f, err
			default:
				started = true
				h.socket = socket
				return h, nil, nil
			}
		case <-timeout.C:
			h.end()
			return nil, nil, fmt.Errorf("the session host did not answer in %s (see %s)", hostStartWait, logPath)
		case <-sigCtx.Done():
			h.end()
			return nil, nil, fmt.Errorf("start the session host: %w", context.Cause(sigCtx))
		}
	}
}

// handshakeLine takes one line of the host's handshake: a notice goes to
// notices; ready (its socket), a refusal (f) or an error end the handshake
// (end). What the terminal gets is escaped: the host's error and notices
// can quote the server or the agent.
func handshakeLine(s string, notices io.Writer) (socket string, f *Failure, end bool, err error) {
	switch {
	case strings.HasPrefix(s, hsNotice):
		if notices != nil {
			fmt.Fprintln(notices, printable(strings.TrimPrefix(s, hsNotice)))
		}
	case strings.HasPrefix(s, hsReady):
		return strings.TrimPrefix(s, hsReady), nil, true, nil
	case strings.HasPrefix(s, hsFailed):
		f = &Failure{}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(s, hsFailed)), f); err != nil {
			return "", nil, true, fmt.Errorf("the session host refused: %s", printable(s))
		}
		return "", f, true, nil
	case strings.HasPrefix(s, hsError):
		return "", nil, true, errors.New(printable(strings.TrimPrefix(s, hsError)))
	}
	return "", nil, false, nil
}

// Attach runs this terminal on h until the session ends: nil, or an
// *agentrun.ExitCodeError with the agent's exit status when it failed. An
// interrupt before the terminal attached, or a failure to attach, ends the
// host.
func (h *StartedHost) Attach(in io.Reader, out io.Writer) error {
	// From here Ctrl-C is the terminal's interrupt: taken before StartHost's
	// handling stops, so none falls in between.
	sig, stopSignals := notifyTerminal()
	defer stopSignals()
	conn, err := dialHost(h.ctx, h.socket)
	if err == nil && h.ctx.Err() != nil {
		_ = conn.Close()
		err = fmt.Errorf("attach to the session host: %w", context.Cause(h.ctx))
	}
	h.stop()
	if err != nil {
		h.end()
		return err
	}
	h.attached()
	defer conn.Close()
	ended, err := runView(h.program, h.session, conn, in, out, sig, false)
	if ended { // Claude, the console and the stream end together
		printDelivery(out, awaitHost(h.exited, sig.interrupts, hostFinishWait), h.logPath, h.cmd.Process.Pid)
	}
	return err
}

// printDelivery says, once a session ended, what its host (pid) wrote at
// the end of its run's part of the log (its summary of what was streamed,
// all its lines), or that the host still sends the session's last events.
func printDelivery(out io.Writer, how finish, logPath string, pid int) {
	if how == finishExited {
		for _, line := range endSummary(logPath, pid) {
			fmt.Fprintln(out, printable(line)) // it can carry the agent's stderr line
		}
		return
	}
	fmt.Fprintf(out, "still sending the session's last events to Entire; see %s\n", logPath)
}

// terminalSignals are the signals a terminal's process takes: Ctrl-C
// (interrupts, the view's to forward) and SIGTERM and SIGHUP (terminated:
// the terminal closed).
type terminalSignals struct {
	interrupts chan os.Signal
	terminated chan os.Signal
}

// notifyTerminal registers a terminal's signals; stop unregisters them.
func notifyTerminal() (sig *terminalSignals, stop func()) {
	sig = &terminalSignals{interrupts: make(chan os.Signal, 1), terminated: make(chan os.Signal, 1)}
	signal.Notify(sig.interrupts, os.Interrupt)
	// SIGTERM and SIGHUP end the attach, so the terminal is restored on the
	// way out; the host sees the connection go.
	if sigs := withoutInterrupt(hostSignals); len(sigs) > 0 { // Notify with none relays every signal
		signal.Notify(sig.terminated, sigs...)
	}
	return sig, func() { signal.Stop(sig.interrupts); signal.Stop(sig.terminated) }
}

// runView runs a terminal on conn until the session ends (ended, and the
// agent's exit status as an *agentrun.ExitCodeError when it failed), the
// terminal detaches (nil: the session keeps running), its process is told
// to end (an error naming the signal: the session keeps running) or the
// host is gone (an error saying how to resume the session). A reattached
// terminal whose input (no terminal) ends detaches; the first ends the
// session.
func runView(program, session string, conn net.Conn, in io.Reader, out io.Writer, sig *terminalSignals, reattached bool) (ended bool, err error) {
	var killed atomic.Value // the signal that ended the attach
	attached := make(chan struct{})
	defer close(attached)
	go func() {
		select {
		case s := <-sig.terminated:
			killed.Store(s.String())
			_ = conn.Close() // it ends the view's read
		case <-attached:
		}
	}()
	code, err := (&view{conn: conn, in: in, out: out, interrupts: sig.interrupts, detachAtEOF: reattached}).run()
	if s, ok := killed.Load().(string); ok {
		return false, fmt.Errorf("the terminal was ended (%s); the session keeps running, and `entire stream %s:%s --console` reattaches", s, program, session)
	}
	if errors.Is(err, errDetached) {
		fmt.Fprintf(out, "Detached: the session keeps running; `entire stream %s:%s --console` reattaches.\n", program, session)
		return false, nil
	}
	if errors.Is(err, errHostGone) {
		return false, fmt.Errorf("%w; resume it with `entire stream %s:%s --console`", err, program, session)
	}
	if err != nil {
		return false, err
	}
	return true, exitStatus(program, code, nil)
}

// How awaitHost ended.
type finish int

const (
	finishExited finish = iota
	finishInterrupted
	finishTimedOut
)

// awaitHost waits for the host of a session that ended to exit, at most
// wait, or until the person's Ctrl-C.
func awaitHost(exited <-chan struct{}, interrupts <-chan os.Signal, wait time.Duration) finish {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-exited:
		return finishExited
	case <-interrupts:
		return finishInterrupted
	case <-timer.C:
		return finishTimedOut
	}
}

// withoutInterrupt is sigs but os.Interrupt, which the terminal's Ctrl-C
// handling has its own channel for.
func withoutInterrupt(sigs []os.Signal) []os.Signal {
	return slices.DeleteFunc(slices.Clone(sigs), func(s os.Signal) bool { return s == os.Interrupt })
}

// attachedByte, written to the host's stdin, says a terminal attached: the
// host no longer ends when the pipe closes.
const attachedByte = 'a'

// attached tells the host a terminal attached (the command may now leave).
func (h *StartedHost) attached() {
	if h.start != nil {
		_, _ = h.start.Write([]byte{attachedByte}) //nolint:errcheck // a host that is gone needs no word
		_ = h.start.Close()
	}
}

// end ends the host: its stdin closed (it ends the agent and reports the
// session's end, as on SIGTERM, which Unix gets too), and kills it if it
// hasn't ended in hostEndWait. It returns once the host's process is gone.
func (h *StartedHost) end() {
	if h.start != nil {
		_ = h.start.Close() // before attached: the host ends
	}
	_ = terminateHost(h.cmd.Process) //nolint:errcheck // Windows: the closed stdin asks
	select {
	case <-h.exited:
		return
	case <-time.After(hostEndWait):
	}
	_ = h.cmd.Process.Kill() //nolint:errcheck // one that ended already is as good
	<-h.exited
}

// exitStatus is a view's result as the command's.
func exitStatus(program string, code int, err error) error {
	switch {
	case err != nil:
		return err
	case code != 0:
		return &agentrun.ExitCodeError{Code: code, Agent: program}
	}
	return nil
}

// dialHost connects to the host at socket, a host of this user only.
func dialHost(ctx context.Context, socket string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, fmt.Errorf("attach to the session host: %w", err)
	}
	if err := peerIsThisUser(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("attach to the session host: can't confirm %s's host is this user's: %w; not attaching", socket, err)
	}
	return conn, nil
}

// openLog opens the session's status log for appending, never through a
// link.
func openLog(path string) (*os.File, error) {
	if path == "" {
		return nil, errors.New("no log path")
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err //nolint:wrapcheck // the caller says what
	}
	defer root.Close()
	return localfs.OpenAppend(root, filepath.Base(path)) //nolint:wrapcheck // as above
}

// logTail is how much of a log's end lastLine reads, logWhole how much
// endSummary reads (more than a log grows to before it moves aside:
// agentrun's maxLogBytes); noLog is lastLine's answer without one.
const (
	logTail  = 8 << 10
	logWhole = 2 << 20
	noLog    = "no log"
)

// lastLine is the last non-empty line of the log at path, cut to 500
// bytes and escaped (the agent's stderr may end it): why a host ended
// before its handshake.
func lastLine(path string) string {
	text, ok := logTailText(path, logTail)
	if !ok {
		return noLog
	}
	text = strings.TrimSpace(text)
	return printable(cutBytes(text[strings.LastIndexByte(text, '\n')+1:], 500))
}

// logTailText is the last n bytes of the log at path (ok false when it
// can't be read).
func logTailText(path string, n int64) (text string, ok bool) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return "", false
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, filepath.Base(path))
	if err != nil {
		return "", false
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", false
	}
	from := max(st.Size()-n, 0)
	data, err := io.ReadAll(io.NewSectionReader(f, from, st.Size()-from))
	if err != nil {
		return "", false
	}
	return string(data), true
}

// endSummary is what host pid wrote at the end of its run's part of the
// log at path, the part its stamped "(pid <pid>): streaming started" line
// (agentrun.RunStarted) starts and the next run's start ends: the lines
// after its stamped end (agentrun.RunEnded), its summary, each cut to 500
// bytes; the part's last line when it has no end (it crashed). Nothing
// without a log or without the run's start in it: an earlier run's lines
// (a refused run's, a crashed host's) are never this run's summary.
func endSummary(path string, pid int) []string {
	text, ok := logTailText(path, logWhole)
	if !ok {
		return nil
	}
	start := strings.LastIndex(text, fmt.Sprintf("(pid %d): %s\n", pid, agentrun.RunStarted))
	if start < 0 {
		return nil
	}
	part := text[start:]
	part = part[strings.IndexByte(part, '\n')+1:]
	if next := strings.Index(part, " "+agentrun.RunStarted+"\n"); next >= 0 { // a later run's start: its line's beginning
		part = part[:strings.LastIndexByte(part[:next], '\n')+1]
	}
	part = strings.TrimSpace(part)
	summary := part[strings.LastIndexByte(part, '\n')+1:]
	if end := strings.LastIndex(part, " "+agentrun.RunEnded+"\n"); end >= 0 {
		summary = part[end+len(agentrun.RunEnded)+2:]
	} else if strings.HasSuffix(part, " "+agentrun.RunEnded) {
		summary = ""
	}
	var lines []string
	for l := range strings.SplitSeq(summary, "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, cutBytes(l, 500))
		}
	}
	return lines
}

// handshake is the host's side: its stdout until it says ready, failed or
// error; notices may come before.
type handshake struct {
	mu sync.Mutex
	w  io.WriteCloser
}

func (hs *handshake) write(kind, text string, last bool) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	if hs.w == nil {
		return
	}
	_, _ = io.WriteString(hs.w, kind+strings.ReplaceAll(text, "\n", " ")+"\n") //nolint:errcheck // a command gone sees no host
	if last {
		_ = hs.w.Close()
		hs.w = nil
	}
}

func (hs *handshake) ready(socket string) { hs.write(hsReady, socket, true) }
func (hs *handshake) fail(err error)      { hs.write(hsError, err.Error(), true) }
func (hs *handshake) notice(text string)  { hs.write(hsNotice, text, false) }

func (hs *handshake) refuse(f Failure) {
	data, err := json.Marshal(f)
	if err != nil {
		hs.fail(fmt.Errorf("refused: %s", f.Kind))
		return
	}
	hs.write(hsFailed, string(data), true)
}

// PrintFailure prints f as the terminal shows a failure, its values (the
// server's machine name, the agent's version and stderr) escaped.
func PrintFailure(w io.Writer, f Failure, n Names) {
	fmt.Fprintln(w, printable(withFix(f.Message(n))))
}
