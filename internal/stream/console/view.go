package console

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"golang.org/x/term"
)

// The longest lines either side reads: a terminal's line is a prompt or an
// answer; the host's may carry a long tool line.
const (
	maxHostLine = 16 << 20
	// maxEditorLine is x/term's maxLineLength: the line editor drops a
	// key typed on a line this long (a paste has no limit).
	maxEditorLine = 4096
)

// view is a terminal attached to a host: it prints what the host sends
// (output lines, permission prompts, the status line) and sends what the
// person types: prompts and typed slash commands, y/n to an open
// permission, Ctrl-C to stop the running turn. It holds no session state
// beyond the open permissions it can answer and the prompts it sent.
type view struct {
	conn net.Conn
	in   io.Reader // the terminal's input
	out  io.Writer // the terminal's output
	// interrupts are the SIGINTs this process took (Ctrl-C without a line
	// editor); nil: none.
	interrupts <-chan os.Signal

	sendMu  sync.Mutex
	enc     *json.Encoder
	mu      sync.Mutex
	w       io.Writer // out, or the line editor
	eol     string    // "\r\n" in raw mode
	pending []openReq // open permissions, oldest first
	// numbered is the last number given to a permission: each one gets the
	// next, never reused, so a number typed late can't name another.
	numbered int
	// late: a permission shown here was resolved by someone else (or
	// expired) since the last line typed, so a bare y/n may have been
	// meant for it: it answers nothing. answered are the open permissions
	// answered here, whose resolution doesn't make a later y/n late.
	late     bool
	answered map[string]bool
	// replaying counts down the history a state said follows it (the
	// kept entries, from before this terminal attached or caught up):
	// a resolution there was nobody's answer typed here, and makes
	// nothing late.
	replaying int
	// editor: a line editor already shows each line typed; sent are the
	// prompts sent from it whose echo from the host is still to come, and
	// not printed again.
	editor bool
	sent   []string
	status StatusView
	// dropped: the line editor dropped a key typed on the line being read
	// (input's goroutine only).
	dropped bool
	// detachAtEOF: the end of input that is no terminal detaches (a
	// reattached terminal) instead of ending the session.
	detachAtEOF bool
}

// noticeInputEnded is what a terminal says when its input (no terminal)
// ends.
const noticeInputEnded = "Input ended: the session ends once no turn runs."

// errHostGone is a host whose connection ended without saying why.
var errHostGone = errors.New("the session's host went away")

// errDetached is a terminal that detached: the session keeps running.
var errDetached = errors.New("detached from the session")

// run renders and reads until the host says the session ended; it
// returns the agent's exit status then.
func (v *view) run() (int, error) {
	v.enc = json.NewEncoder(v.conn)
	v.w, v.eol = v.out, "\n"
	var line *term.Terminal
	if f, ok := v.in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		if old, err := term.MakeRaw(int(f.Fd())); err == nil {
			defer term.Restore(int(f.Fd()), old) //nolint:errcheck // best effort
			watch := &ctrlWatch{r: v.in, interrupt: func() { v.send(wireMsg{Type: msgInterrupt}) }}
			line = term.NewTerminal(struct {
				io.Reader
				io.Writer
			}{watch, v.out}, "> ")
			line.SetBracketedPasteMode(true)
			line.AutoCompleteCallback = v.watchLimit
			defer line.SetBracketedPasteMode(false)
			defer v.endEditor(line)
			v.w, v.eol = line, "\r\n"
			v.editor = true
			// The editor wraps its lines at the terminal's size, kept up on
			// resizes.
			fd := int(f.Fd())
			size := func() {
				if w, h, err := term.GetSize(fd); err == nil {
					_ = line.SetSize(w, h) //nolint:errcheck // a size it can't take stays as it was
				}
			}
			size()
			if len(resizeSignals) > 0 {
				resized := make(chan os.Signal, 1)
				signal.Notify(resized, resizeSignals...)
				defer signal.Stop(resized)
				done := make(chan struct{})
				defer close(done)
				go func() {
					for {
						select {
						case <-resized:
							size()
						case <-done:
							return
						}
					}
				}()
			}
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	if v.interrupts != nil {
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-v.interrupts:
					v.send(wireMsg{Type: msgInterrupt})
				}
			}
		}()
	}
	// The input isn't joined: it waits on the terminal's next read, which
	// only the person or the process's exit ends.
	go v.input(line)
	br := bufio.NewReader(v.conn)
	for {
		data, err := readLine(br, maxHostLine)
		if errors.Is(err, errLineTooLong) {
			v.skipped()
			continue
		}
		if err != nil {
			return 1, errHostGone
		}
		var m wireMsg
		if json.Unmarshal(data, &m) != nil {
			v.skipped()
			continue
		}
		switch m.Type {
		case msgEnded:
			return m.Code, nil
		case msgDetached:
			return 0, errDetached
		}
		v.render(m)
	}
}

// endEditor takes the editor's "> " prompt and the line left typed, all
// its rows, off the screen as the view ends: what the command prints then
// (Detached: …, the host gone, the session's end) starts on a clean line.
// The prompt goes first, under the editor's lock: one it draws later (its
// next ReadLine) is empty. Then the editor's own Write clears its rows up
// to the edited line's first, wherever the cursor is in it, and marks that
// spot (DECSC) before it redraws the line; back there (DECRC), erasing to
// the screen's end takes every row of it. All under the view's lock, as
// the view's other writes. Best effort: a key typed after the view ended
// is still echoed by the editor, whose reads end only with the process.
func (v *view) endEditor(line *term.Terminal) {
	v.mu.Lock()
	defer v.mu.Unlock()
	line.SetPrompt("")
	_, _ = line.Write([]byte(saveCursor))                  //nolint:errcheck // best effort, as above
	_, _ = io.WriteString(v.out, restoreCursor+eraseBelow) //nolint:errcheck // as above
}

// The escapes endEditor writes: save and restore the cursor (DECSC, DECRC),
// erase from the cursor to the screen's end (ED).
const (
	saveCursor    = "\x1b7"
	restoreCursor = "\x1b8"
	eraseBelow    = "\x1b[J"
)

func (v *view) send(m wireMsg) {
	v.sendMu.Lock()
	defer v.sendMu.Unlock()
	_ = v.enc.Encode(m) //nolint:errcheck,errchkjson // a host gone ends the reader
}

// input reads the person's lines: y/n answers an open permission (typed
// tells which), anything else is a prompt (slash commands included). A
// line too long to take whole is not sent, and the terminal says so.
func (v *view) input(line *term.Terminal) {
	var plain *bufio.Reader
	if line == nil {
		plain = bufio.NewReader(v.in)
	}
	for {
		var text string
		var err error
		if line != nil {
			text, err = line.ReadLine()
			if errors.Is(err, term.ErrPasteIndicator) { // a whole line pasted
				err = nil
			}
			if errors.Is(err, io.EOF) { // Ctrl-D: detach
				v.send(wireMsg{Type: msgDetach})
				return
			}
			dropped := v.dropped
			v.dropped = false
			if err == nil && dropped && text != "" {
				v.notice("That line went past the line editor's 4,096 characters; it was not sent.")
				continue
			}
			text = strings.ReplaceAll(text, pasteBreak, "\n")
		} else {
			var b []byte
			b, err = readLine(plain, maxTerminalLine)
			if errors.Is(err, errLineTooLong) {
				v.notice("That line is over 1 MiB; it was not sent.")
				continue
			}
			text = string(b)
		}
		if err != nil && line == nil {
			// The end of input that is no terminal (a pipe, a file,
			// /dev/null): nobody can type here any more.
			if v.detachAtEOF {
				v.send(wireMsg{Type: msgDetach})
			} else {
				v.notice(noticeInputEnded)
				v.send(wireMsg{Type: msgEndWhenIdle})
			}
			return
		}
		if err != nil {
			return // the input ended: the view keeps showing the session
		}
		v.typed(strings.TrimSpace(text))
	}
}

// typed is a line the person typed: /detach, an answer, or a prompt. While
// a permission is open here, a prompt waits: it is refused.
func (v *view) typed(text string) {
	switch {
	case text == "":
		return
	case typedCommand(text) == "/detach":
		v.send(wireMsg{Type: msgDetach})
		return
	}
	if v.answer(text) {
		return
	}
	v.mu.Lock()
	if len(v.pending) > 0 {
		v.print("- Answer y or n first.")
		v.mu.Unlock()
		return
	}
	if v.editor {
		v.sent = append(v.sent, text)
		if len(v.sent) > maxSent {
			v.sent = v.sent[1:]
		}
	}
	v.mu.Unlock()
	v.send(wireMsg{Type: msgPrompt, Text: text})
}

// maxSent bounds the prompts sent whose echo is awaited: one the host
// refused never comes back.
const maxSent = 16

// openReq is an open permission and its number here.
type openReq struct {
	id string
	n  int
}

// answer takes text if it is an answer (y, yes, n, no, alone or with a
// request's number: "y 2"): it answers the open request it names, or says
// why not. A bare one typed after a request shown here was resolved is
// late, and answers nothing, even with one open: only y N answers then.
// Else a bare one answers the one request open, and with several asks
// which. A number given before that is no longer open is late too.
// Anything else (a bare y/n with nothing open or resolved, a number never
// given with none open) is not an answer, and goes as a prompt. Every
// line typed starts a new wait for late answers.
func (v *view) answer(text string) bool {
	allow, n, ok := parseAnswer(text)
	v.mu.Lock()
	late := v.late
	v.late = false
	if !ok {
		v.mu.Unlock()
		return false
	}
	id, say := "", ""
	switch {
	case n == 0 && late:
		say = noticeAnswered
		switch len(v.pending) {
		case 0:
		case 1:
			o := strconv.Itoa(v.pending[0].n)
			say += "\n#" + o + " is open: answer y " + o + " or n " + o + "."
		default:
			say += "\n" + v.many()
		}
	case n == 0 && len(v.pending) == 1:
		id = v.pending[0].id
	case n == 0 && len(v.pending) > 1:
		say = v.many()
	case n > 0 && n <= v.numbered:
		say = noticeAnswered
		for _, o := range v.pending {
			if o.n == n {
				id, say = o.id, ""
			}
		}
	case n > 0 && len(v.pending) > 0:
		say = fmt.Sprintf("There is no request %d: answer %s (n to deny).", n, v.which())
	default:
		v.mu.Unlock()
		return false
	}
	if say != "" {
		for _, l := range strings.Split(say, "\n") {
			v.print("- " + l)
		}
	}
	if id != "" {
		if v.answered == nil {
			v.answered = map[string]bool{}
		}
		v.answered[id] = true
	}
	v.mu.Unlock()
	if id != "" {
		v.send(wireMsg{Type: msgAnswer, RequestID: id, Allow: allow})
	}
	return true
}

// resolved is the end of open permission id here: it makes the next bare
// y/n late unless it was answered here, or is history replayed.
func (v *view) resolved(id string) {
	v.late = v.late || (!v.answered[id] && v.replaying == 0)
	delete(v.answered, id)
}

// skipped is a host's message the view couldn't read: one of the history
// replayed, if any is left.
func (v *view) skipped() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.replaying = max(v.replaying-1, 0)
}

// parseAnswer reads an answer: y, yes, n, no, alone (n 0) or with a
// request's number ("y 2", "n #2"); ok false: text isn't one.
func parseAnswer(text string) (allow bool, n int, ok bool) {
	f := strings.Fields(strings.ToLower(text))
	if len(f) == 0 || len(f) > 2 {
		return false, 0, false
	}
	switch f[0] {
	case "y", "yes":
		allow = true
	case "n", "no":
	default:
		return false, 0, false
	}
	if len(f) == 2 {
		var err error
		if n, err = strconv.Atoi(strings.TrimPrefix(f[1], "#")); err != nil || n < 1 {
			return false, 0, false
		}
	}
	return allow, n, true
}

// many says which requests are open, to name one.
func (v *view) many() string {
	return fmt.Sprintf("%d requests are open: answer %s (n to deny).", len(v.pending), v.which())
}

// which is how to answer each open request: "y 1", "y 1 or y 2", "y 1, y 2
// or y 3".
func (v *view) which() string {
	var ys []string
	for _, o := range v.pending {
		ys = append(ys, "y "+strconv.Itoa(o.n))
	}
	if len(ys) == 1 {
		return ys[0]
	}
	return strings.Join(ys[:len(ys)-1], ", ") + " or " + ys[len(ys)-1]
}

// render prints one message of the host.
func (v *view) render(m wireMsg) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if m.Type != msgState && v.replaying > 0 {
		defer func() { v.replaying-- }() // after it is shown, as history
	}
	switch m.Type {
	case msgState: // the open permissions are the state's, from now on
		open := map[string]bool{}
		for _, p := range m.Lines {
			if p.Permission != nil {
				open[p.Permission.RequestID] = true
			}
		}
		v.pending = slices.DeleteFunc(v.pending, func(o openReq) bool {
			if !open[o.id] {
				v.resolved(o.id)
			}
			return !open[o.id]
		})
		if m.Status != nil {
			v.showStatus(*m.Status)
		}
		for _, p := range m.Lines {
			v.showPermission(p.Permission)
		}
		// The history follows. Set after the sweep above, not before: the
		// permissions it ends were shown here live, and their resolution
		// (while this terminal lagged) makes the next bare y/n late.
		v.replaying = m.Replayed
	case msgLine:
		v.showLine(m.Line)
	case msgPermission:
		v.showPermission(m.Permission)
	case msgStatus:
		if m.Status != nil {
			v.showStatus(*m.Status)
		}
	}
}

func (v *view) print(s string) { fmt.Fprint(v.w, s+v.eol) }

// watchLimit is the line editor's AutoCompleteCallback, which it calls
// with each key typed (never pasted) before it drops a printable one past
// its limit: it notes such a key and changes nothing. An emptied line
// forgets an earlier drop.
func (v *view) watchLimit(l string, _ int, key rune) (string, int, bool) {
	if l == "" {
		v.dropped = false
	}
	printable := key >= ' ' && (key < 0xd800 || key > 0xdbff) // x/term's isPrintable
	if printable && utf8.RuneCountInString(l) >= maxEditorLine {
		v.dropped = true
	}
	return "", 0, false
}

// notice prints one of the view's own notices.
func (v *view) notice(s string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.print("- " + s)
}

func (v *view) showLine(l *Line) {
	if l == nil {
		return
	}
	indent := strings.Repeat("  ", l.Depth)
	switch l.Kind {
	case linePrompt:
		if i := slices.Index(v.sent, l.Text); i >= 0 { // typed here: the editor shows it
			v.sent = slices.Delete(v.sent, i, i+1)
			return
		}
		v.print("> " + printable(asTyped(l.Text)))
	case linePagePrompt: // never one this terminal typed
		v.print("From the page: " + printable(asTyped(l.Text)))
	case lineTool:
		v.print(indent + "* " + printable(l.Text))
	case lineNotice:
		v.print("- " + printable(l.Text))
	case lineFailure:
		v.print("! " + printable(withFix(l.Text, l.Fix)))
	default:
		for _, t := range strings.Split(l.Text, "\n") {
			v.print(indent + printableText(t))
		}
	}
}

// asTyped is a prompt as the line editor shows it while typed: each line
// break of a paste as pasteBreak (⏎), not an escaped \n.
func asTyped(prompt string) string {
	return typedBreaks.Replace(prompt)
}

// typedBreaks are a prompt's line breaks: CRLF and LF, and the Unicode
// line and paragraph separators (U+2028, U+2029), which a page's text may
// carry: each one pasteBreak.
var typedBreaks = strings.NewReplacer("\r\n", pasteBreak, "\n", pasteBreak, "\u2028", pasteBreak, "\u2029", pasteBreak)

// withFix is a failure and its fix ("": none) as the terminal says them:
// the fix a sentence of its own, ending with a period (endSentence).
func withFix(what, fix string) string {
	if fix == "" {
		return what
	}
	return strings.TrimSuffix(what, ".") + ". " + endSentence(fix)
}

// endSentence is s ending with a period, unless it ends one already
// (before a closing quote, bracket or backtick too) or ends with a URL or
// a path, which a period would break when copied.
func endSentence(s string) string {
	if strings.HasSuffix(strings.TrimRight(s, "\"')]`”’"), ".") ||
		strings.HasSuffix(s, "!") || strings.HasSuffix(s, "?") {
		return s
	}
	last := s[strings.LastIndexAny(s, " \t")+1:]
	for _, p := range []string{"/", "~/", "./", "../"} {
		if strings.HasPrefix(last, p) {
			return s
		}
	}
	if strings.Contains(last, "://") {
		return s
	}
	return s + "."
}

func (v *view) showPermission(p *PermissionView) {
	if p == nil {
		return
	}
	n := 0
	if i := slices.IndexFunc(v.pending, func(o openReq) bool { return o.id == p.RequestID }); i >= 0 {
		n = v.pending[i].n // a state's again: it keeps its number
		v.pending = slices.Delete(v.pending, i, i+1)
		if p.Outcome != "" {
			v.resolved(p.RequestID)
		}
	}
	if p.Outcome != "" {
		num := ""
		if n > 0 {
			num = "#" + strconv.Itoa(n) + " "
		}
		v.print("  " + num + printable(p.Tool) + ": " + printable(p.Outcome))
		return
	}
	if n == 0 {
		v.numbered++
		n = v.numbered
	}
	v.pending = append(v.pending, openReq{id: p.RequestID, n: n})
	who := ""
	if p.Subagent != "" {
		who = " (" + printable(p.Subagent) + ")"
	}
	v.print("? #" + strconv.Itoa(n) + " Allow " + printable(p.Tool) + who + ": " + printable(v.summaryAbove(p.Summary)) + " [y/n]")
}

// maxSummaryLines bounds the lines of a summary a terminal prints above
// its permission prompt (the summary itself is at most 16 KiB).
const maxSummaryLines = 60

// atxHeading is a Markdown ATX heading's marks: 1 to 6 #, then a space.
var atxHeading = regexp.MustCompile(`^#{1,6}[ \t]+`)

// summaryAbove prints a summary of several lines (ExitPlanMode's plan, a
// command with a heredoc) above the prompt, indented, at most
// maxSummaryLines of them, and returns the prompt's one line: its first
// line, without a Markdown heading's marks. A one-line summary is the
// prompt's line as it is.
func (v *view) summaryAbove(summary string) string {
	lines := strings.Split(strings.ReplaceAll(strings.TrimSpace(summary), "\r\n", "\n"), "\n")
	if len(lines) < 2 {
		return summary
	}
	for _, l := range lines[:min(len(lines), maxSummaryLines)] {
		v.print("    " + printableText(l))
	}
	if more := len(lines) - maxSummaryLines; more > 0 {
		v.print(fmt.Sprintf("    … (%d more lines)", more))
	}
	return atxHeading.ReplaceAllString(lines[0], "")
}

func (v *view) showStatus(s StatusView) {
	if s == v.status {
		return
	}
	v.status = s
	parts := []string{printable(s.Phase)}
	for _, p := range []string{modeLabel(s.Mode), s.Agent} {
		if p != "" {
			parts = append(parts, printable(p))
		}
	}
	v.print("[" + strings.Join(parts, " | ") + "]")
}

// modeLabels are the permission modes as the session's page names them;
// another mode shows as the agent says it.
var modeLabels = map[string]string{
	"default":     "Ask",
	"acceptEdits": "Accept edits",
	"plan":        "Plan",
	"auto":        "Auto mode",
	modeBypass:    "Bypass",
}

// modeLabel is mode as the status line shows it.
func modeLabel(mode string) string {
	if l, ok := modeLabels[mode]; ok {
		return l
	}
	return mode
}

// ctrlWatch is the line editor's input in raw mode. It takes Ctrl-C out
// and calls interrupt: x/term would end the line with io.EOF and keep the
// byte, so every later read would end the same way, as Ctrl-D does. The
// line being typed stays, to send or edit. Inside a bracketed paste it
// passes Ctrl-C on as text and turns each line break into pasteBreak, so
// the editor keeps a paste of several lines on the line being typed (with
// no length limit), and Enter sends it as one prompt; input turns
// pasteBreak back into newlines (a pasted pasteBreak too).
type ctrlWatch struct {
	r         io.Reader
	interrupt func()
	pasting   bool
	held      []byte // a read's end that may start a paste marker or a CRLF
	out       []byte // filtered, not yet read
	err       error  // r's, after out
	buf       [4096]byte
}

// pasteBreak stands for a line break inside a paste, in the editor's line.
const pasteBreak = "\u23ce" // ⏎

var (
	pasteStart = []byte("\x1b[200~")
	pasteEnd   = []byte("\x1b[201~")
)

func (c *ctrlWatch) Read(p []byte) (int, error) {
	for len(c.out) == 0 {
		if c.err != nil {
			return 0, c.err
		}
		n, err := c.r.Read(c.buf[:])
		c.err = err
		in := c.held
		c.held = nil
		c.filter(append(in, c.buf[:n]...), err != nil)
	}
	n := copy(p, c.out)
	c.out = c.out[n:]
	return n, nil
}

// filter adds in to out; at the end of the input (end) nothing is held.
func (c *ctrlWatch) filter(in []byte, end bool) {
	for i := 0; i < len(in); i++ {
		rest := in[i:]
		marker := pasteStart
		if c.pasting {
			marker = pasteEnd
		}
		switch {
		case !end && len(rest) < len(marker) && bytes.HasPrefix(marker, rest),
			!end && c.pasting && len(rest) == 1 && rest[0] == '\r':
			c.held = append([]byte(nil), rest...)
			return
		case bytes.HasPrefix(rest, marker):
			c.pasting = !c.pasting
			c.out = append(c.out, marker...)
			i += len(marker) - 1
		case !c.pasting && rest[0] == 3: // Ctrl-C
			c.interrupt()
		case c.pasting && (rest[0] == '\r' || rest[0] == '\n'):
			if rest[0] == '\r' && len(rest) > 1 && rest[1] == '\n' {
				i++
			}
			c.out = append(c.out, pasteBreak...)
		default:
			c.out = append(c.out, rest[0])
		}
	}
}

// printable is s with every control character (C0, DEL, C1) and every
// Unicode format character (Cf: bidi overrides and isolates, zero-width
// characters, U+FEFF) shown as a visible escape (^[ for ESC, \r, \n, \t,
// ^G, \u009b, \u202e): what the agent, a tool or the server made up must
// not move the cursor, clear the line, fake a prompt, or reorder or hide
// what the terminal shows.
func printable(s string) string { return escapeControls(s, false) }

// printableText is printable for the lines of a text: it keeps tabs (its
// newlines are split on before).
func printableText(s string) string { return escapeControls(s, true) }

func escapeControls(s string, keepTab bool) string {
	if !strings.ContainsFunc(s, isControl) {
		return s
	}
	var b strings.Builder
	for _, c := range s {
		switch {
		case !isControl(c) || (keepTab && c == '\t'):
			b.WriteRune(c)
		case c == '\r':
			b.WriteString(`\r`)
		case c == '\n':
			b.WriteString(`\n`)
		case c == '\t':
			b.WriteString(`\t`)
		case c == 0x7f:
			b.WriteString("^?")
		case c < 0x20:
			b.WriteString("^" + string('@'+c))
		default: // C1, a format character
			fmt.Fprintf(&b, `\u%04x`, c)
		}
	}
	return b.String()
}

// isControl is a C0 or C1 control, DEL, or a format character (Cf) other
// than the zero-width joiner and non-joiner, which join emoji and letters
// in place and can't reorder or hide text.
func isControl(c rune) bool {
	return c < 0x20 || (c >= 0x7f && c <= 0x9f) || (unicode.Is(unicode.Cf, c) && c != '\u200c' && c != '\u200d')
}
