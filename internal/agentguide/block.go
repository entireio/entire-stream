package agentguide

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// line is one line of an instruction file: its text without the line
// ending, and its byte offsets in the file (end past the line ending).
type line struct {
	text       string
	start, end int
}

func splitLines(s string) []line {
	var lines []line
	for start := 0; start < len(s); {
		end := strings.IndexByte(s[start:], '\n')
		if end < 0 {
			end = len(s)
		} else {
			end += start + 1
		}
		lines = append(lines, line{strings.TrimSuffix(strings.TrimSuffix(s[start:end], "\n"), "\r"), start, end})
		start = end
	}
	return lines
}

// fence follows Markdown's fenced code blocks: a line of three or more `
// or ~, indented at most three spaces (or right after a list item's marker),
// opens one, unless a backtick fence's info string holds a backtick (inline
// code, as CommonMark has it), and a line of at least as many of the same
// character closes it. A fence opened in a list item also ends with the
// item: at a non-blank line indented less than the item's content (code
// takes no lazy continuation), which is then read afresh.
type fence struct {
	char  byte
	width int
	item  int // the content column of the list item the fence opened in, else 0
}

// update reports whether text is inside a code block (its opening and
// closing lines included).
func (f *fence) update(text string) bool {
	t := strings.TrimLeft(text, " ")
	lead := len(text) - len(t)
	if f.char != 0 && f.item > 0 && t != "" && lead < f.item {
		f.char, f.item = 0, 0 // the list item, and its fence, ended
	}
	if f.char != 0 && f.item > 0 {
		lead -= f.item // a closing fence is placed against the item's content
	}
	if lead > 3 {
		return f.char != 0
	}
	item := 0
	if f.char == 0 {
		if m := listMarker.FindString(t); m != "" {
			t, item = t[len(m):], len(text)-len(t)+len(m)
		}
	}
	if t == "" || (t[0] != '`' && t[0] != '~') {
		return f.char != 0
	}
	n := len(t) - len(strings.TrimLeft(t, t[:1]))
	switch {
	case n < 3:
		return f.char != 0
	case f.char == 0 && t[0] == '`' && strings.Contains(t[n:], "`"):
		return false // inline code, not a fence
	case f.char == 0:
		f.char, f.width, f.item = t[0], n, item
	case t[0] == f.char && n >= f.width && strings.TrimSpace(t[n:]) == "":
		f.char, f.item = 0, 0
	}
	return true
}

// listMarker is a list item's marker at the start of a line (-, *, + or a
// number with . or ), then spaces), which a fence may follow.
var listMarker = regexp.MustCompile(`^(?:[-*+]|[0-9]{1,9}[.)]) +`)

// span is where the managed block is in a file: from the start of its begin
// line to the end of its end line (its line ending included).
type span struct {
	start, end int
	found      bool
	// openAtEnd: the file ends inside a code block (a fence never closed),
	// so a block added at the end would be code, not instructions.
	openAtEnd bool
}

// findBlock finds the managed block. A marker counts only as a whole line
// of its own (spaces around it and a CRLF allowed) outside code blocks; a
// marker anywhere else (quoted in prose, inside a code block) or markers that
// don't pair are refused, rather than guess and overwrite the user's text.
func findBlock(s string) (span, error) {
	var sp span
	var f fence
	begin := -1
	for i, l := range splitLines(s) {
		code := f.update(l.text)
		has := strings.Contains(l.text, beginMarker) || strings.Contains(l.text, endMarker)
		if !has {
			continue
		}
		t := strings.TrimSpace(l.text)
		switch {
		case code:
			return span{}, fmt.Errorf("line %d: an entire-stream marker inside a code block; move or remove it, then run again", i+1)
		case t == beginMarker && begin < 0 && !sp.found:
			begin, sp.start = i, l.start
		case t == endMarker && begin >= 0:
			sp.end, sp.found, begin = l.end, true, -1
		case t == beginMarker || t == endMarker:
			return span{}, fmt.Errorf("line %d: %s without its pair (or a second block); fix the markers by hand, then run again", i+1, t)
		default:
			return span{}, fmt.Errorf("line %d: an entire-stream marker inside other text; init-agents only edits a block whose markers are lines of their own, so move or remove it, then run again", i+1)
		}
	}
	if begin >= 0 {
		return span{}, fmt.Errorf("%s without %s; fix it by hand, then run again", beginMarker, endMarker)
	}
	sp.openAtEnd = f.char != 0
	return sp, nil
}

// eolOf is the file's line ending: CRLF when its first line ends so.
func eolOf(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 && s[i-1] == '\r' {
		return "\r\n"
	}
	return "\n"
}

// blockWith is the block with the line ending eol.
func blockWith(eol string) string {
	return strings.ReplaceAll(block, "\n", eol)
}

// withBlock returns s with the block current. A file without one gets it
// at the end, after a blank line when s ends with a line ending and after
// just one when it doesn't (a file without a final newline), so
// withoutBlock can give s back exactly. An empty, existing file gets a blank
// line first, so withoutBlock leaves it empty rather than deletes it.
func withBlock(s string, exists bool) (string, error) {
	sp, err := findBlock(s)
	if err != nil {
		return "", err
	}
	eol := eolOf(s)
	b := blockWith(eol)
	switch {
	case sp.found:
		return s[:sp.start] + b + s[sp.end:], nil
	case s == "" && !exists:
		return b, nil
	case sp.openAtEnd:
		return "", errors.New("ends inside a code block (a ``` or ~~~ fence never closed), so the guide added at the end would be code; close the fence, then run again")
	default: // "a\n" gets "a\n\n<block>", "a" gets "a\n<block>", "" gets "\n<block>"
		return s + eol + b, nil
	}
}

// withoutBlock returns s without the block, and whether s was the block
// alone (a file init-agents created). A block at the end takes with it the
// line ending withBlock put before it.
func withoutBlock(s string) (rest string, alone bool, err error) {
	sp, err := findBlock(s)
	if err != nil || !sp.found {
		return s, false, err
	}
	before, after := s[:sp.start], s[sp.end:]
	if before == "" && after == "" {
		return "", true, nil
	}
	if after == "" {
		eol := eolOf(s)
		before = strings.TrimSuffix(before, eol)
	}
	return before + after, false, nil
}
