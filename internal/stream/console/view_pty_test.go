//go:build darwin || linux

package console

import (
	"io"
	"os"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// newPtyViewRig runs a view on a pseudo-terminal, so it puts it in raw
// mode and reads through the line editor; the test types on the master.
func newPtyViewRig(t *testing.T) (*viewRig, *os.File) {
	t.Helper()
	master, slave := openPty(t)
	if err := unix.IoctlSetWinsize(int(slave.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 24, Col: 80}); err != nil {
		t.Fatal(err)
	}
	r := newViewRigOn(t, slave)
	t.Cleanup(func() { // before openPty's: the terminal restored before its descriptors go
		_ = r.host.Close()
		<-r.done
	})
	r.out.waitFor(t, "> ") // raw mode, reading
	return r, master
}

func typeKeys(t *testing.T, master *os.File, keys string) {
	t.Helper()
	if _, err := io.WriteString(master, keys); err != nil {
		t.Fatal(err)
	}
}

// Ctrl-C at a terminal stops the turn, whether one runs or not, and does
// nothing else: the line being typed stays, to be sent with Enter.
func TestViewCtrlCInterruptsOnly(t *testing.T) {
	r, master := newPtyViewRig(t)
	r.say(wireMsg{Type: msgStatus, Status: &StatusView{Phase: phaseActive}}, "[active]")
	typeKeys(t, master, "\x03")
	if m := r.next(); m.Type != msgInterrupt {
		t.Fatalf("Ctrl-C mid-turn sent %+v", m)
	}
	r.say(wireMsg{Type: msgStatus, Status: &StatusView{Phase: phaseIdle}}, "[idle]")
	typeKeys(t, master, "wa\x03")
	if m := r.next(); m.Type != msgInterrupt {
		t.Fatalf("Ctrl-C while idle sent %+v", m)
	}
	typeKeys(t, master, "it\r")
	if m := r.next(); m.Type != msgPrompt || m.Text != "wait" {
		t.Fatalf("then Enter sent %+v", m)
	}
}

// At a terminal the line editor already shows a prompt typed: the host's
// echo of it is not printed again; one typed elsewhere is.
func TestViewSkipsItsOwnEcho(t *testing.T) {
	const prompt = "tests too"
	r, master := newPtyViewRig(t)
	typeKeys(t, master, prompt+"\r")
	if m := r.next(); m.Type != msgPrompt || m.Text != prompt {
		t.Fatalf("Enter sent %+v", m)
	}
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: linePrompt, Text: prompt}}, "")
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: linePrompt, Text: prompt}}, "> "+prompt) // the same, from another terminal
	r.say(wireMsg{Type: msgLine, Line: &Line{Kind: lineText, Text: "hi"}}, "hi")
	if n := strings.Count(r.out.String(), prompt); n != 2 {
		t.Fatalf("the prompt shown %d times, want 2 (typed, then the other terminal's): %q", n, r.out.String())
	}
}

// A paste of several lines is one prompt, sent with Enter, after what was
// typed before it; bracketed paste is on while the view reads, off after.
func TestViewPasteIsOnePrompt(t *testing.T) {
	r, master := newPtyViewRig(t)
	r.out.waitFor(t, "\x1b[?2004h")
	typeKeys(t, master, "look: \x1b[200~one\r\ntwo\nthree\x1b[201~")
	r.out.waitFor(t, "three")
	typeKeys(t, master, "\r")
	if m := r.next(); m.Type != msgPrompt || m.Text != "look: one\ntwo\nthree" {
		t.Fatalf("the paste sent %+v", m)
	}
	r.say(wireMsg{Type: msgEnded}, "")
	<-r.done
	// The line editor may still redraw its prompt after the view ends;
	// what counts is that paste mode was turned off last.
	if out := r.out.String(); strings.LastIndex(out, "\x1b[?2004l") < strings.LastIndex(out, "\x1b[?2004h") {
		t.Fatalf("bracketed paste left on: %q", out[max(0, len(out)-40):])
	}
}

// A typed line that went past the line editor's limit lost keys: it is not
// sent, and the terminal says so, even after editing it back under the
// limit; one emptied (Ctrl-U) and typed anew is. A paste has no limit.
func TestViewLongLines(t *testing.T) {
	r, master := newPtyViewRig(t)
	over := strings.Repeat("x", maxEditorLine+10)
	// Typed from a goroutine: a line sent by mistake would block the
	// view's reads, and the typing with them, before the check below.
	typed := make(chan error, 1)
	go func() {
		_, err := io.WriteString(master, over+"\r"+
			over+"\x7f\r"+ // Backspace: under the limit again
			over+"\x15fine\r") // Ctrl-U
		typed <- err
	}()
	if m := r.next(); m.Type != msgPrompt || m.Text != "fine" {
		t.Fatalf("after the refused lines sent %d characters, want %q", len(m.Text), "fine")
	}
	if n := strings.Count(r.out.String(), "- That line went past the line editor's 4,096 characters; it was not sent."); n != 2 {
		t.Fatalf("%d notices, want 2", n)
	}
	if err := <-typed; err != nil {
		t.Fatal(err)
	}
	for _, long := range []string{strings.Repeat("y", maxEditorLine), strings.Repeat("z", 2*maxEditorLine)} {
		typeKeys(t, master, "\x1b[200~"+long+"\x1b[201~\r")
		if m := r.next(); m.Type != msgPrompt || m.Text != long {
			t.Fatalf("a paste of %d sent %d characters", len(long), len(m.Text))
		}
	}
}

// Ctrl-D on an empty line detaches, after a Ctrl-C too; on a line being
// typed it deletes the key under the cursor.
func TestViewCtrlDDetaches(t *testing.T) {
	r, master := newPtyViewRig(t)
	typeKeys(t, master, "\x03")
	if m := r.next(); m.Type != msgInterrupt {
		t.Fatalf("Ctrl-C sent %+v", m)
	}
	typeKeys(t, master, "ab\x02\x04\r") // Ctrl-B: left
	if m := r.next(); m.Type != msgPrompt || m.Text != "a" {
		t.Fatalf("Ctrl-D on a line, then Enter, sent %+v", m)
	}
	typeKeys(t, master, "\x04")
	if m := r.next(); m.Type != msgDetach {
		t.Fatalf("Ctrl-D on an empty line sent %+v", m)
	}
}

// As the view ends (detached here), the editor's "> " and a line left
// typed go: what the command prints next starts on a clean line, at its
// first column.
func TestViewEndsOnACleanLine(t *testing.T) {
	r, master := newPtyViewRig(t)
	typeKeys(t, master, "half typed")
	r.out.waitFor(t, "half typed")
	r.say(wireMsg{Type: msgDetached}, "")
	<-r.done
	if line, col := lastScreenLine(r.out.String()); line != "" || col != 0 {
		t.Fatalf("the view ended with %q on the cursor's line, at column %d", line, col)
	}
}

// lastScreenLine is what a terminal shows on its cursor's line after out,
// and the cursor's column: carriage returns, erase-line, cursor left and
// right are applied; other escapes are ignored.
func lastScreenLine(out string) (string, int) {
	if i := strings.LastIndex(out, "\n"); i >= 0 {
		out = out[i+1:]
	}
	var screen []rune
	col := 0
	for i := 0; i < len(out); i++ {
		c := out[i]
		switch {
		case c == '\r':
			col = 0
		case c == 0x1b && i+1 < len(out) && out[i+1] == '[':
			j := i + 2
			for j < len(out) && (out[j] < 0x40 || out[j] > 0x7e) {
				j++
			}
			if j == len(out) {
				return string(screen), col
			}
			n, err := strconv.Atoi(out[i+2 : j])
			if err != nil {
				n = 1
			}
			switch out[j] {
			case 'K':
				screen = screen[:min(col, len(screen))]
			case 'D':
				col = max(col-n, 0)
			case 'C':
				col += n
			}
			i = j
		default:
			for len(screen) <= col {
				screen = append(screen, ' ')
			}
			screen[col] = rune(c)
			col++
		}
	}
	return strings.TrimRight(string(screen), " "), col
}
