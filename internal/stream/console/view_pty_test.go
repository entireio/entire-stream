//go:build darwin || linux

package console

import (
	"io"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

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

// Ctrl-D on an empty line ends the input, after a Ctrl-C too: the session
// ends once no turn runs. On a line being typed it deletes the key under
// the cursor.
func TestViewCtrlDEndsTheInput(t *testing.T) {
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
	if m := r.next(); m.Type != msgEndWhenIdle {
		t.Fatalf("Ctrl-D on an empty line sent %+v", m)
	}
	r.out.waitFor(t, noticeInputEnded)
}

// As the view ends (the session ended here), the editor's "> " and the line left
// typed go, every row of it, even one wider than the terminal with the
// cursor moved back to its first row: what the command prints next
// starts on a clean line, at its first column.
func TestViewEndsOnACleanLine(t *testing.T) {
	for _, tc := range []struct {
		name, typed, moves string
		pos                int // the cursor's place in the line once the keys were handled
	}{
		{"one row", "half typed", "", 10},
		{"wider than the terminal, the cursor back on its first row", strings.Repeat("x", 200), strings.Repeat("\x1b[D", 150), 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, master := newPtyViewRig(t)
			typeKeys(t, master, tc.typed+tc.moves)
			deadline := time.Now().Add(10 * time.Second)
			for {
				s, row, col := screenOf(r.out.String(), ptyWidth)
				at := s.col + tc.pos
				if strings.Contains(strings.Join(s.lines, ""), tc.typed) && row == s.row+at/ptyWidth && col == at%ptyWidth {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the keys never reached the screen: %q", r.out.String())
				}
				time.Sleep(5 * time.Millisecond)
			}
			r.say(wireMsg{Type: msgEnded}, "")
			<-r.done
			s, row, col := screenOf(r.out.String(), ptyWidth)
			if col != 0 {
				t.Fatalf("the cursor ended at column %d", col)
			}
			for i, l := range s.lines {
				if i >= row && l != "" || strings.Contains(l, "x") || strings.Contains(l, "half") {
					t.Fatalf("row %d still shows %q (the cursor on row %d): %q", i, l, row, s.lines)
				}
			}
		})
	}
}

// ptyWidth is newPtyViewRig's terminal width.
const ptyWidth = 80

// screen is what a terminal of a width shows after an output.
type screen struct {
	lines    []string
	row, col int // where the last "> " prompt's line starts
}

// screenOf plays out on a terminal width wide, with no scrolling: it
// applies printable characters (wrapping at the width as xterm does),
// carriage return, line feed, cursor up, down, left and right, erase in
// line and below, and save and restore the cursor; other escapes are
// ignored. It returns the screen, and the cursor's row and column; the
// screen's own row and col are where its last "> " prompt starts.
func screenOf(out string, width int) (s screen, row, col int) {
	var grid [][]rune
	put := func(r rune) {
		for len(grid) <= row {
			grid = append(grid, nil)
		}
		for len(grid[row]) <= col {
			grid[row] = append(grid[row], ' ')
		}
		grid[row][col] = r
	}
	pending := false // the cursor past the last column: the next character wraps
	savedRow, savedCol := 0, 0
	s.row, s.col = -1, -1
	for i := 0; i < len(out); i++ {
		c := out[i]
		switch {
		case c == '\r':
			col, pending = 0, false
		case c == '\n':
			row, pending = row+1, false
		case c == 0x1b && i+1 < len(out) && out[i+1] == '7':
			savedRow, savedCol, i = row, col, i+1
		case c == 0x1b && i+1 < len(out) && out[i+1] == '8':
			row, col, pending, i = savedRow, savedCol, false, i+1
		case c == 0x1b && i+1 < len(out) && out[i+1] == '[':
			j := i + 2
			for j < len(out) && (out[j] < 0x40 || out[j] > 0x7e) {
				j++
			}
			if j == len(out) {
				i = j
				break
			}
			n, err := strconv.Atoi(out[i+2 : j])
			if err != nil || n == 0 {
				n = 1
			}
			pending = false
			switch out[j] {
			case 'A':
				row = max(row-n, 0)
			case 'B':
				row += n
			case 'C':
				col = min(col+n, width-1)
			case 'D':
				col = max(col-n, 0)
			case 'K':
				if row < len(grid) {
					grid[row] = grid[row][:min(col, len(grid[row]))]
				}
			case 'J':
				if row < len(grid) {
					grid[row] = grid[row][:min(col, len(grid[row]))]
					grid = grid[:row+1]
				}
			}
			i = j
		case c >= 0x20:
			if pending {
				row, col, pending = row+1, 0, false
			}
			if c == '>' && i+1 < len(out) && out[i+1] == ' ' {
				s.row, s.col = row, col+2
			}
			put(rune(c))
			if col++; col == width {
				col, pending = width-1, true
			}
		}
	}
	for _, l := range grid {
		s.lines = append(s.lines, strings.TrimRight(string(l), " "))
	}
	return s, row, col
}
