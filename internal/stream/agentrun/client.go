package agentrun

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"

	"golang.org/x/term"
)

// termClient is a terminal attached to a host: it renders what the host
// sends and sends what the person types. It holds no session state beyond
// the pending permissions and the command list.
type termClient struct {
	agent    string
	program  string // "claude": an *ExitCodeError names it
	conn     net.Conn
	in       io.Reader // the terminal's input
	out      io.Writer // the terminal's output
	mu       sync.Mutex
	pending  []string // waiting permission requests, oldest first
	commands []SlashCommand
	status   string
	line     *term.Terminal // nil without a terminal
	sent     []string       // prompts sent, not yet echoed back by the host
	code     int            // the agent's exit status, when the host said it failed
	ref      string         // the session's reference, to reattach
	machine  string         // the host's machine and checkout
	path     string
	ended    bool // the host said the session ended
	detached bool // this terminal asked to detach
}

// ErrDetached is a terminal that detached: the session keeps running.
var ErrDetached = errors.New("detached from the session")

// syncWriter serializes writes from the renderer and the line editor.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p) //nolint:wrapcheck // the writer's own error
}

// ctrlWatch passes input through, noting a Ctrl-C byte (raw mode): x/term
// reports Ctrl-C and Ctrl-D alike as io.EOF.
type ctrlWatch struct {
	r        io.Reader
	mu       sync.Mutex
	sawCtrlC bool
}

func (c *ctrlWatch) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	for _, b := range p[:n] {
		if b == 3 {
			c.mu.Lock()
			c.sawCtrlC = true
			c.mu.Unlock()
		}
	}
	return n, err //nolint:wrapcheck // the reader's own
}

func (c *ctrlWatch) takeCtrlC() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	saw := c.sawCtrlC
	c.sawCtrlC = false
	return saw
}

// run renders and reads until the host closes the connection.
func (c *termClient) run(_ context.Context) error {
	enc := json.NewEncoder(c.conn)
	var encMu sync.Mutex
	send := func(m wireMsg) {
		encMu.Lock()
		defer encMu.Unlock()
		if err := enc.Encode(m); err != nil {
			return // the host is gone: the reader ends
		}
	}
	watch := &ctrlWatch{r: c.in}
	if f, ok := c.in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		if old, err := term.MakeRaw(int(f.Fd())); err == nil {
			defer term.Restore(int(f.Fd()), old) //nolint:errcheck // best effort
			c.line = term.NewTerminal(struct {
				io.Reader
				io.Writer
			}{watch, c.out}, "› ")
			c.line.AutoCompleteCallback = c.complete
		}
	} else {
		// Cooked mode: Ctrl-C is SIGINT.
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt)
		defer signal.Stop(sig)
		go func() {
			for range sig {
				send(wireMsg{Type: msgInterrupt})
			}
		}()
	}
	go c.input(watch, send)
	dec := json.NewDecoder(bufio.NewReader(c.conn))
	for {
		var m wireMsg
		if err := dec.Decode(&m); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) {
				return c.closed()
			}
			if connReset(err) { // the host died (killed)
				c.mu.Lock()
				spoke := c.ref != ""
				c.mu.Unlock()
				if !spoke { // this terminal's connection still waited in its backlog
					return fmt.Errorf("attach to the session host: %w (%w)", ErrHostGone, err)
				}
				return c.closed()
			}
			return fmt.Errorf("the session host: %w", err)
		}
		c.render(m)
	}
}

// input sends what the person types.
func (c *termClient) input(watch *ctrlWatch, send func(wireMsg)) {
	readLine := func() (string, error) {
		if c.line != nil {
			return c.line.ReadLine()
		}
		return "", nil
	}
	var sc *bufio.Scanner
	if c.line == nil {
		sc = bufio.NewScanner(watch)
		readLine = func() (string, error) {
			if sc.Scan() {
				return sc.Text(), nil
			}
			return "", io.EOF
		}
	}
	for {
		text, err := readLine()
		if c.line == nil && strings.ContainsRune(text, 3) { // a piped Ctrl-C byte (tests)
			text = strings.ReplaceAll(text, "\x03", "")
			send(wireMsg{Type: msgInterrupt})
		}
		if err != nil {
			if watch.takeCtrlC() {
				send(wireMsg{Type: msgInterrupt})
				continue
			}
			c.detach(send) // Ctrl-D
			return
		}
		if strings.TrimSpace(text) == "/detach" {
			c.detach(send)
			return
		}
		if m, ok := c.answer(text); ok {
			send(m)
			continue
		}
		if strings.TrimSpace(text) != "" {
			c.sentPrompt(text)
			send(wireMsg{Type: msgPrompt, Text: text})
		}
	}
}

// sentPrompt notes a prompt this terminal sent: the line editor shows it
// already, so the host's echo of it isn't printed again.
func (c *termClient) sentPrompt(text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, text)
}

// echoed reports whether prompt line l is this terminal's own, shown
// already by its line editor (and takes it off the sent list).
func (c *termClient) echoed(l Line) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.Kind != linePrompt || l.Via != "" {
		return false
	}
	i := slices.Index(c.sent, l.Text)
	if i < 0 {
		return false // another terminal's
	}
	c.sent = c.sent[i+1:] // earlier ones never came back (a command refused here)
	return c.line != nil
}

// sessionEnded says the session ended: with a line editor, on a line of
// its own and with no prompt redrawn after it, so the shell's prompt
// comes on a line of its own.
func (c *termClient) sessionEnded() {
	if c.line != nil {
		c.line.SetPrompt("")
	}
	c.print("Session ended\n")
}

// detach asks the host to detach this terminal.
func (c *termClient) detach(send func(wireMsg)) {
	c.mu.Lock()
	c.detached = true
	c.mu.Unlock()
	send(wireMsg{Type: msgDetach})
}

// closed is run's end once the host closed the connection: the session
// ended (nil, or the agent's exit status), or this terminal detached.
func (c *termClient) closed() error {
	c.mu.Lock()
	ended, code, detached, ref, machine, path := c.ended, c.code, c.detached, c.ref, c.machine, c.path
	c.mu.Unlock()
	switch {
	case !ended && detached:
		c.print("Detached. Session keeps running. Reattach: entire stream " + ref + "\n")
		return ErrDetached
	case !ended && ref == "": // closed before it said anything (it refused this terminal)
		return nil
	case !ended: // the host died (killed): no end said
		if c.line != nil {
			c.line.SetPrompt("") // the shell's prompt comes on a line of its own
		}
		program, session, _ := strings.Cut(ref, ":")
		var b strings.Builder
		PrintFailure(&b, Failure{Kind: FailHostGone, Program: program, Session: session, Machine: machine, Path: path})
		c.print(b.String())
		return &ExitCodeError{Code: 1, Agent: "entire stream"} // said: nothing more to print
	case code != 0:
		return &ExitCodeError{Code: code, Agent: c.program}
	}
	return nil
}

// answer reads text as an answer to the oldest waiting permission.
func (c *termClient) answer(text string) (wireMsg, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pending) == 0 {
		return wireMsg{}, false
	}
	word, reason, _ := strings.Cut(strings.TrimSpace(text), " ")
	switch strings.ToLower(word) {
	case "a", "allow":
		return wireMsg{Type: msgAnswer, RequestID: c.pending[0], Allow: true}, true
	case "d", "deny":
		return wireMsg{Type: msgAnswer, RequestID: c.pending[0], Reason: strings.TrimSpace(reason)}, true
	}
	return wireMsg{}, false
}

// complete is Tab completion of a command the agent offers.
func (c *termClient) complete(line string, _ int, key rune) (string, int, bool) {
	if key != '\t' || !strings.HasPrefix(line, "/") || strings.Contains(line, " ") {
		return "", 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var match string
	for _, cmd := range c.commands {
		if strings.HasPrefix("/"+cmd.Name, line) {
			if match != "" {
				return "", 0, false // ambiguous
			}
			match = "/" + cmd.Name + " "
		}
	}
	if match == "" {
		return "", 0, false
	}
	return match, len(match), true
}

func (c *termClient) print(s string) {
	if c.line != nil {
		_, _ = c.line.Write([]byte(s)) //nolint:errcheck // a closed terminal ends the client
		return
	}
	_, _ = io.WriteString(c.out, s) //nolint:errcheck // as above
}

func (c *termClient) render(m wireMsg) {
	switch m.Type {
	case msgHistory:
		c.mu.Lock()
		c.ref, c.machine, c.path = m.Ref, m.Machine, m.Path
		c.mu.Unlock()
		for _, h := range m.Lines {
			c.render(h)
		}
	case msgMessage:
		switch {
		case m.Line == nil:
		case c.echoed(*m.Line): // shown as typed; its note only
			if m.Line.Note != "" {
				c.print("  (" + m.Line.Note + ")\n")
			}
		default:
			c.print(c.format(*m.Line))
		}
	case msgPermission:
		c.permission(*m.Permission)
	case msgEnded:
		c.mu.Lock()
		c.ended, c.code = true, m.Code
		c.mu.Unlock()
		c.sessionEnded()
	case msgCommands:
		c.mu.Lock()
		c.commands = m.Commands
		c.mu.Unlock()
	case msgStatus:
		parts := []string{m.Status.Phase}
		for _, part := range []string{m.Status.Mode, m.Status.Agent} {
			if part != "" {
				parts = append(parts, part)
			}
		}
		s := "· " + strings.Join(append(parts, "web control: "+m.Status.WebControl), " · ")
		if m.Status.Tasks > 0 {
			s += fmt.Sprintf(" · %d background", m.Status.Tasks)
		}
		if s != c.status { // printed when it changes
			c.status = s
			c.print(s + "\n")
		}
	}
}

func (c *termClient) format(l Line) string {
	indent, bullet := "", "● "
	if l.Depth > 0 {
		indent = "  ⎿ "
	}
	switch l.Kind {
	case linePrompt:
		via := ""
		if l.Via == viaWeb {
			via = "(web) "
		}
		note := ""
		if l.Note != "" {
			note = "  (" + l.Note + ")"
		}
		return "› " + via + l.Text + note + "\n"
	case lineTool:
		if l.Text == "done" {
			return indent + "done\n"
		}
		return indent + bullet + l.Text + "\n"
	case lineText:
		if l.Depth > 0 {
			return indent + l.Text + "\n"
		}
		return c.agent + ": " + l.Text + "\n"
	case lineFailure:
		s := "✗ " + l.Text + "\n"
		if l.Fix != "" {
			s += "  → " + l.Fix + "\n"
		}
		return s
	case lineNotice:
		return "· " + l.Text + "\n"
	}
	return l.Text + "\n"
}

func (c *termClient) permission(p PermissionView) {
	c.mu.Lock()
	if p.Outcome == "" {
		c.pending = append(c.pending, p.RequestID)
	} else {
		for i, id := range c.pending {
			if id == p.RequestID {
				c.pending = append(c.pending[:i], c.pending[i+1:]...)
				break
			}
		}
	}
	c.mu.Unlock()
	if p.Outcome != "" {
		mark := "✓ "
		if !strings.HasPrefix(p.Outcome, "Allowed") {
			mark = "✗ "
		}
		line := mark + p.Tool + " `" + p.Summary + "`: " + p.Outcome + "\n"
		if p.Fix != "" {
			line += "  → " + p.Fix + "\n"
		}
		c.print(line)
		return
	}
	who := ""
	if p.Subagent != "" {
		who = " (" + p.Subagent + ")"
	}
	also := ""
	if p.Web {
		also = "   (also on entire.com)"
	}
	c.print("⚠ Permission" + who + ": " + p.Tool + " `" + p.Summary + "` — [a]llow [d]eny" + also + "\n")
}
