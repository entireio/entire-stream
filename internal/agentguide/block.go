package agentguide

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/text"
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

// blockParser reads CommonMark's blocks only: code blocks are decided at
// block level, and the inline parsers (links, emphasis) cost quadratic time
// on hostile input (a 256 KiB line of "[a](" took 23 s), which an
// instruction file from a cloned repo could hold.
var blockParser = parser.NewParser(parser.WithBlockParsers(parser.DefaultBlockParsers()...))

// maxNesting is how many block quotes and list items a line may open
// before findBlock refuses the file: CommonMark's container parsing slows
// with the depth (a line of 256 Ki ">" took 18 s), and no instruction file
// a person writes nests near this deep.
const maxNesting = 100

// tooDeep reports whether a line of s opens more than maxNesting block
// quotes or list items.
func tooDeep(lines []line) bool {
	for _, l := range lines {
		t, depth := l.text, 0
		for depth <= maxNesting {
			t = strings.TrimLeft(t, " \t")
			if strings.HasPrefix(t, ">") {
				t = t[1:]
			} else if m := listMarker.FindString(t); m != "" {
				t = t[len(m):]
			} else {
				break
			}
			depth++
		}
		if depth > maxNesting {
			return true
		}
	}
	return false
}

var errTooDeep = fmt.Errorf("a line nests more than %d block quotes or list items; init-agents won't parse it, so remove the nesting, then run again", maxNesting)

// listMarker is a list item's marker (-, *, + or a number with . or ),
// then a space or the line's end).
var listMarker = regexp.MustCompile(`^(?:[-*+]|[0-9]{1,9}[.)])(?:[ \t]|$)`)

// codeLines reports, for each of lines (s's), whether CommonMark puts it
// in a code block (fenced or indented), as goldmark, a CommonMark parser,
// reads s. A fence's own opening and closing lines are not marked: a
// marker can't be one of them (it would be the fence's info string, which
// findBlock refuses as a marker inside other text).
func codeLines(s string, lines []line) []bool {
	in := make([]bool, len(lines))
	doc := blockParser.Parse(text.NewReader([]byte(s)))
	_ = ast.Walk(doc, func(n ast.Node, entering bool) (ast.WalkStatus, error) { //nolint:errcheck // the walker returns none
		if !entering || (n.Kind() != ast.KindFencedCodeBlock && n.Kind() != ast.KindCodeBlock) {
			return ast.WalkContinue, nil
		}
		segs := n.Lines()
		for k := range segs.Len() {
			start := segs.At(k).Start
			if i := sort.Search(len(lines), func(i int) bool { return lines[i].end > start }); i < len(lines) {
				in[i] = true
			}
		}
		return ast.WalkSkipChildren, nil
	})
	return in
}

// span is where the managed block is in a file: from the start of its begin
// line to the end of its end line (its line ending included).
type span struct {
	start, end int
	found      bool
}

// findBlock finds the managed block. A marker counts only as a whole line
// of its own (spaces around it and a CRLF allowed) outside code blocks; a
// marker anywhere else (quoted in prose, inside a code block) or markers that
// don't pair are refused, rather than guess and overwrite the user's text.
func findBlock(s string) (span, error) {
	var sp span
	begin := -1
	lines := splitLines(s)
	var code []bool // parsed only when a marker turns up
	for i, l := range lines {
		has := strings.Contains(l.text, beginMarker) || strings.Contains(l.text, endMarker)
		if !has {
			continue
		}
		t := strings.TrimSpace(l.text)
		if code == nil {
			if tooDeep(lines) {
				return span{}, errTooDeep
			}
			code = codeLines(s, lines)
		}
		switch {
		case code[i]:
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
	default: // "a\n" gets "a\n\n<block>", "a" gets "a\n<block>", "" gets "\n<block>"
		next := s + eol + b
		if _, err := findBlock(next); errors.Is(err, errTooDeep) {
			return "", err
		} else if err != nil {
			// The file ends inside a code block (a fence never closed, as
			// CommonMark reads it): the block added there would be code.
			return "", errors.New("ends inside a code block (a ``` or ~~~ fence never closed), so the guide added at the end would be code; close the fence, then run again")
		}
		return next, nil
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
