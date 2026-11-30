//go:build unix

package agentrun

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/creack/pty"
	"golang.org/x/term"
)

// agentTTY is the pseudo-terminal the agent runs on when entire stream types
// into it (InboxEnv): the user's terminal is put in raw mode, its keys are
// copied to the agent and the agent's output to the terminal, and Type
// writes text as if the user typed it.
type agentTTY struct {
	master  *os.File
	restore func()
	mu      sync.Mutex // one write to the agent at a time
	outDone chan struct{}
}

// startInTTY starts cmd on a new pseudo-terminal the size of in, or returns
// errNotTerminal without starting it when in or out is not a terminal.
func startInTTY(cmd *exec.Cmd, in io.Reader, out io.Writer) (*agentTTY, error) {
	inF, ok := in.(*os.File)
	if !ok || !term.IsTerminal(int(inF.Fd())) {
		return nil, errNotTerminal
	}
	outF, ok := out.(*os.File)
	if !ok || !term.IsTerminal(int(outF.Fd())) {
		return nil, errNotTerminal
	}
	size, _ := pty.GetsizeFull(inF) //nolint:errcheck // nil: the default size
	state, err := term.MakeRaw(int(inF.Fd()))
	if err != nil {
		return nil, fmt.Errorf("put the terminal in raw mode: %w", err)
	}
	master, err := pty.StartWithSize(cmd, size)
	if err != nil {
		_ = term.Restore(int(inF.Fd()), state) //nolint:errcheck // best effort, the start failed
		return nil, fmt.Errorf("on a pseudo-terminal: %w", err)
	}
	t := &agentTTY{master: master, outDone: make(chan struct{})}
	winch := make(chan os.Signal, 1)
	signal.Notify(winch, syscall.SIGWINCH)
	stopWinch := make(chan struct{})
	go func() {
		for {
			select {
			case <-winch:
				_ = pty.InheritSize(inF, master) //nolint:errcheck // a missed resize
			case <-stopWinch:
				return
			}
		}
	}()
	var once sync.Once
	t.restore = func() {
		once.Do(func() {
			signal.Stop(winch)
			close(stopWinch)
			_ = term.Restore(int(inF.Fd()), state) //nolint:errcheck // nothing better to do
		})
	}
	go func() {
		_, _ = io.Copy(outF, master) //nolint:errcheck // until the agent's side closes
		close(t.outDone)
	}()
	go func() {
		// Left blocked on the terminal once the agent exits; the process
		// ends soon after.
		buf := make([]byte, 4096)
		for {
			n, err := inF.Read(buf)
			if n > 0 {
				t.write(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()
	return t, nil
}

func (t *agentTTY) write(b []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, _ = t.master.Write(b) //nolint:errcheck // the agent may have exited
}

// typeEnterDelay separates the text from its Enter: an agent's TUI takes
// text and a carriage return that arrive together for a paste, and
// doesn't submit it.
const typeEnterDelay = 100 * time.Millisecond

// Type types text into the agent and presses Enter.
func (t *agentTTY) Type(text string) {
	t.write([]byte(text))
	time.Sleep(typeEnterDelay)
	t.write([]byte("\r"))
}

// Close, once the agent has exited, lets its last output reach the
// terminal (at most a second), restores the terminal and closes the
// pseudo-terminal.
func (t *agentTTY) Close() {
	select {
	case <-t.outDone:
	case <-time.After(time.Second):
	}
	t.restore()
	_ = t.master.Close()
}
