package console

import (
	"bufio"
	"errors"
	"io"
)

// The longest lines either side reads: a terminal's line is a prompt or an
// answer; the host's may carry a long tool line.
const (
	maxTerminalLine = 1 << 20
	maxHostLine     = 16 << 20
	// maxEditorLine is x/term's maxLineLength: the line editor drops a
	// key typed on a line this long (a paste has no limit).
	maxEditorLine = 4096
)

// errLineTooLong is a line over the bound: it was read to its end and
// dropped.
var errLineTooLong = errors.New("line too long")

// readLine reads one line of br, without its ending, of at most limit
// bytes: a longer one is read to its end and dropped (errLineTooLong). At
// the end of the input, a last line without an ending is returned, then
// io.EOF.
func readLine(br *bufio.Reader, limit int) ([]byte, error) {
	var buf []byte
	long := false
	for {
		chunk, err := br.ReadSlice('\n')
		if !long {
			if len(buf)+len(chunk) > limit+1 { // +1: the newline
				long, buf = true, nil
			} else {
				buf = append(buf, chunk...)
			}
		}
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case err != nil && (long || len(buf) == 0):
			if long {
				return nil, errLineTooLong
			}
			return nil, err //nolint:wrapcheck // io.EOF stays io.EOF
		case err != nil && !errors.Is(err, io.EOF):
			return nil, err //nolint:wrapcheck // the connection's own
		case long:
			return nil, errLineTooLong
		}
		if n := len(buf); n > 0 && buf[n-1] == '\n' {
			buf = buf[:n-1]
		}
		return buf, nil
	}
}
