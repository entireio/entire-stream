package console

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// keepAwake keeps the machine from idle-sleeping while a turn runs, with the
// system's inhibitor (awakeCommand): started at a turn's start, stopped at
// its end and at the session's. It works on a goroutine of its own, so the
// host's loop only says what it wants (set) and never waits on a process. A
// missing inhibitor is logged once, never fatal.
type keepAwake struct {
	agent   string
	log     func(string)
	command func(agent string) *exec.Cmd // awakeCommand; tests replace it

	mu     sync.Mutex
	want   bool
	closed bool
	wake   chan struct{}
	done   chan struct{}

	cmd     *exec.Cmd // set by the worker only, under mu
	exited  chan struct{}
	missing bool // the worker's
	stderr  *limitedBuffer
	name    string // the inhibitor's program
}

func newKeepAwake(agent string, log func(string)) *keepAwake {
	a := &keepAwake{agent: agent, log: log, command: awakeCommand, wake: make(chan struct{}, 1), done: make(chan struct{})}
	go a.work()
	return a
}

// set asks for the inhibitor running (a turn runs) or not, without waiting.
func (a *keepAwake) set(active bool) {
	a.mu.Lock()
	a.want = active
	a.mu.Unlock()
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// close stops the inhibitor and the worker, and waits for both.
func (a *keepAwake) close() {
	a.mu.Lock()
	a.want, a.closed = false, true
	a.mu.Unlock()
	select {
	case a.wake <- struct{}{}:
	default:
	}
	<-a.done
}

func (a *keepAwake) work() {
	defer close(a.done)
	for {
		select {
		case <-a.wake:
		case <-a.exited: // nil without an inhibitor: never ready
			a.endedByItself()
			continue
		}
		a.mu.Lock()
		want, closed := a.want, a.closed
		a.mu.Unlock()
		switch {
		case want && a.cmd == nil && !a.missing:
			a.start()
		case !want && a.cmd != nil:
			// An inhibitor that ended by itself was reaped: its pid may be
			// another process's now, so it is never signalled then.
			select {
			case <-a.exited:
				a.endedByItself()
			default:
				killAwake(a.cmd)
				<-a.exited
				a.clear()
			}
		}
		if closed {
			return
		}
	}
}

// clear forgets the inhibitor that ended.
func (a *keepAwake) clear() {
	a.mu.Lock()
	a.cmd, a.exited = nil, nil
	a.mu.Unlock()
}

// endedByItself handles an inhibitor that exited without being told to (no
// logind or polkit, say): logged once with what it said, and not started
// again.
func (a *keepAwake) endedByItself() {
	said := strings.Join(strings.Fields(a.stderr.String()), " ")
	if said != "" {
		said = ": " + said
	}
	a.clear()
	a.missing = true
	a.log(fmt.Sprintf("console: the machine can't be kept awake during turns: %s ended on its own%s", a.name, said))
}

func (a *keepAwake) start() {
	cmd := a.command(a.agent)
	if cmd == nil {
		return // none here
	}
	a.stderr = &limitedBuffer{max: 500}
	cmd.Stderr = a.stderr
	cmd.WaitDelay = time.Second // a child (cat) holding stderr's pipe must not hold Wait
	exited, err := startAwake(cmd)
	if err != nil {
		a.missing = true
		a.log(fmt.Sprintf("console: cannot keep the machine awake during turns: %v", err))
		return
	}
	a.name = filepath.Base(cmd.Path)
	a.mu.Lock()
	a.cmd, a.exited = cmd, exited
	a.mu.Unlock()
}

// limitedBuffer keeps the first max bytes written; the inhibitor's stderr.
type limitedBuffer struct {
	mu  sync.Mutex
	max int
	b   []byte
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.b = append(l.b, p[:min(len(p), max(l.max-len(l.b), 0))]...)
	return len(p), nil
}

func (l *limitedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.ToValidUTF8(string(l.b), "")
}

// running reports whether the inhibitor runs (tests).
func (a *keepAwake) running() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cmd != nil
}
