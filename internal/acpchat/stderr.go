package acpchat

import (
	"io"
	"os"
	"sync"
	"time"
)

// stderrTailSize bounds how much of the agent's stderr is kept.
const stderrTailSize = 4096

// stderrSettle bounds how long Settled waits for the agent's last stderr.
const stderrSettle = 200 * time.Millisecond

// StderrTail keeps the end of the agent's stderr (an io.Writer), so a
// failure report can say what the agent printed last.
type StderrTail struct {
	mu   sync.Mutex
	buf  []byte
	cut  bool          // the start of the output was dropped
	done chan struct{} // closed at EOF of the pipe from Pipe, if any
}

func (t *StderrTail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - stderrTailSize; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
		t.cut = true
	}
	return len(p), nil
}

// String returns the kept tail, starting at a line boundary when cut.
func (t *StderrTail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := string(t.buf)
	if t.cut {
		for i := 0; i < len(s); i++ {
			if s[i] == '\n' {
				return s[i+1:]
			}
		}
	}
	return s
}

// Pipe returns a pipe for the agent's stderr: pass w as the agent's stderr
// and close it once the agent started. What the agent writes is kept here
// and copied to also, if not nil. Nothing waits for the copy, so a child
// the agent leaves holding the pipe cannot hold up the agent's exit.
func (t *StderrTail) Pipe(also io.Writer) (w *os.File, err error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	t.mu.Lock()
	t.done = done
	t.mu.Unlock()
	var dst io.Writer = t
	if also != nil {
		dst = io.MultiWriter(also, t)
	}
	go func() {
		defer close(done)
		defer r.Close()
		_, _ = io.Copy(dst, r)
	}()
	return w, nil
}

// Settled is String once the agent's stderr reached EOF (with Pipe), or
// after stderrSettle at most: an agent that just exited may still have
// output in the pipe.
func (t *StderrTail) Settled() string {
	t.mu.Lock()
	done := t.done
	t.mu.Unlock()
	if done != nil {
		timer := time.NewTimer(stderrSettle)
		select {
		case <-done:
		case <-timer.C:
		}
		timer.Stop()
	}
	return t.String()
}
