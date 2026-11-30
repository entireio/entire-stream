//go:build unix

package agentrun

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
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
	keys    io.Closer // the user's keys, read until Close
}

// cancelableReader reads terminal fd, waiting for keys with select(2) (poll
// doesn't take terminals on macOS) alongside a pipe that Close writes to,
// so Close ends a read in progress: a blocking read of the terminal can't
// be stopped, and would swallow what the user types once the agent exited.
// The terminal's flags are left as they are (O_NONBLOCK would be its
// stdout's and the shell's too).
func cancelableReader(fd int) (io.ReadCloser, error) {
	var wake [2]int
	if err := unix.Pipe(wake[:]); err != nil {
		return nil, fmt.Errorf("a pipe to stop reading the terminal: %w", err)
	}
	return &terminalKeys{fd: fd, wakeR: wake[0], wakeW: wake[1]}, nil
}

type terminalKeys struct {
	fd, wakeR, wakeW int
	once             sync.Once
}

// Read waits for keys or Close, then reads what is there; io.EOF once
// closed.
func (k *terminalKeys) Read(buf []byte) (int, error) {
	for {
		var set unix.FdSet
		set.Set(k.fd)
		set.Set(k.wakeR)
		if _, err := unix.Select(max(k.fd, k.wakeR)+1, &set, nil, nil, nil); err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return 0, fmt.Errorf("wait for keys: %w", err)
		}
		if set.IsSet(k.wakeR) {
			_ = unix.Close(k.wakeR)
			return 0, io.EOF
		}
		if set.IsSet(k.fd) {
			n, err := unix.Read(k.fd, buf)
			if errors.Is(err, unix.EINTR) || errors.Is(err, unix.EAGAIN) {
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("read the terminal: %w", err)
			}
			if n == 0 {
				return 0, io.EOF
			}
			return n, nil
		}
	}
}

// Close wakes a Read waiting, which then ends.
func (k *terminalKeys) Close() error {
	k.once.Do(func() {
		_, _ = unix.Write(k.wakeW, []byte{0}) //nolint:errcheck // a full pipe is already awake
		_ = unix.Close(k.wakeW)
	})
	return nil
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
	keys, err := cancelableReader(int(inF.Fd()))
	if err != nil {
		_ = term.Restore(int(inF.Fd()), state) //nolint:errcheck // best effort
		_ = cmd.Process.Kill()                 //nolint:errcheck // it can't be driven
		_ = master.Close()
		return nil, err
	}
	t := &agentTTY{master: master, outDone: make(chan struct{}), keys: keys}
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
			_ = keys.Close()                       // stops the key copy below, before the terminal is the user's again
			_ = term.Restore(int(inF.Fd()), state) //nolint:errcheck // nothing better to do
		})
	}
	go func() {
		_, _ = io.Copy(outF, master) //nolint:errcheck // until the agent's side closes
		close(t.outDone)
	}()
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := keys.Read(buf)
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

// Type types text into the agent and presses Enter. Control characters
// (but tab) are left out: they are keys of the agent's TUI (Ctrl-C, Esc,
// arrows), not text. Text with nothing else types nothing.
func (t *agentTTY) Type(text string) {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\t' {
			return -1
		}
		return r
	}, text)
	if strings.TrimSpace(text) == "" {
		return
	}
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
