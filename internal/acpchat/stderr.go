package acpchat

import "sync"

// stderrTailSize bounds how much of the agent's stderr is kept.
const stderrTailSize = 4096

// StderrTail keeps the end of the agent's stderr (an io.Writer), so a
// failure report can say what the agent printed last.
type StderrTail struct {
	mu  sync.Mutex
	buf []byte
}

func (t *StderrTail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - stderrTailSize; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
	}
	return len(p), nil
}

// String returns the kept tail, starting at a line boundary when cut.
func (t *StderrTail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := string(t.buf)
	if len(t.buf) == stderrTailSize {
		for i := 0; i < len(s); i++ {
			if s[i] == '\n' {
				return s[i+1:]
			}
		}
	}
	return s
}
