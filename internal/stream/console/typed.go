package console

import "strings"

// typedCommand is the slash command text starts with: its first token
// (the text trimmed and split on jsSpace), in lower case, when it starts
// with "/"; else "". The terminal's prompts and the page's read commands
// with it alike.
func typedCommand(text string) string {
	words := strings.FieldsFunc(text, jsSpace)
	if len(words) == 0 || !strings.HasPrefix(words[0], "/") {
		return ""
	}
	return strings.ToLower(words[0])
}

// jsTrim is s trimmed as JavaScript's String.prototype.trim trims it.
func jsTrim(s string) string { return strings.TrimFunc(s, jsSpace) }

// jsSpace reports whether r is whitespace to JavaScript's trim() and \s
// (WhiteSpace and LineTerminator: the Unicode space separators, tab,
// vertical tab, form feed, no-break space, U+FEFF, and the line
// terminators U+000A, U+000D, U+2028, U+2029). Claude's parser of typed
// commands trims with trim(), so a command after a byte order mark
// ("\ufeff/clear") is still one; Go's unicode.IsSpace would miss U+FEFF
// and take U+0085, which trim() keeps.
func jsSpace(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', 0xa0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff:
		return true
	}
	return r >= 0x2000 && r <= 0x200a
}
