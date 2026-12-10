package console

import "testing"

// A typed command is the trimmed text's first token, split on
// JavaScript's whitespace (U+FEFF too, as Claude's trim() reads it), when
// it starts with "/", in lower case; anything else is no command.
func TestTypedCommand(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]string{
		testExit:              testExit,
		"  /EXIT  ":           testExit,
		"/exit now":           testExit,
		"/clear\tplease":      testClear,
		"/Clear\nnext":        testClear,
		testModelCmd:          testModel,
		"/":                   "/",
		"hello /clear":        "",
		"":                    "",
		"   ":                 "",
		"fix the /exit bug":   "",
		"\ufeff/clear":        testClear,
		"\ufeff/config":       "/config",
		"\u00a0/clear\u3000x": testClear,
		"/clear\u2028next":    testClear,
		"\u200b/clear":        "", // a zero-width space is no whitespace to trim()
		"\u0085/clear":        "", // nor NEL, which Go's unicode.IsSpace counts
	} {
		if got := typedCommand(text); got != want {
			t.Errorf("typedCommand(%q) = %q, want %q", text, got, want)
		}
	}
}

// jsTrim trims what JavaScript's trim() trims, no more.
func TestJSTrim(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"\ufeff\t hi \u2029\u3000": "hi",
		"\u0085hi":                 "\u0085hi",
		"  indented\n":             "indented",
		"\u200a\u2000x\u00a0":      "x",
	} {
		if got := jsTrim(in); got != want {
			t.Errorf("jsTrim(%q) = %q, want %q", in, got, want)
		}
	}
}
