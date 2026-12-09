package console

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
)

// Reads are bounded: a line over the limit is read to its end and dropped,
// and the next line comes whole; a last line without an ending counts.
func TestReadLineIsBounded(t *testing.T) {
	t.Parallel()
	br := bufio.NewReaderSize(strings.NewReader("ok\n"+strings.Repeat("x", 100)+"\nnext\nlast"), 16)
	for _, want := range []struct {
		line string
		err  error
	}{{"ok", nil}, {"", errLineTooLong}, {"next", nil}, {"last", nil}, {"", io.EOF}} {
		line, err := readLine(br, 10)
		if string(line) != want.line || !errors.Is(err, want.err) {
			t.Fatalf("readLine = %q, %v; want %q, %v", line, err, want.line, want.err)
		}
	}
}
