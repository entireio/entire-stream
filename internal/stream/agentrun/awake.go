package agentrun

import (
	"fmt"
	"os/exec"
	"sync"
)

// keepAwake keeps the machine from idle-sleeping while a turn runs, with
// the OS's inhibitor (awakeCommand): started at the turn's start, stopped
// and waited for at its end and at the session's. A missing inhibitor is
// reported once, never fatal.
type keepAwake struct {
	agent   string
	report  func(string)
	mu      sync.Mutex
	cmd     *exec.Cmd
	done    chan struct{}
	missing bool
	// exitReported: an inhibitor that ended by itself was reported.
	exitReported bool
}

func newKeepAwake(agent string, report func(string)) *keepAwake {
	return &keepAwake{agent: agent, report: report}
}

func (a *keepAwake) start() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cmd != nil || a.missing {
		return
	}
	cmd := awakeCommand(a.agent)
	if cmd == nil {
		return // none here
	}
	done, err := startAwake(cmd)
	if err != nil {
		a.missing = true
		a.report("console: cannot keep the machine awake during turns: " + err.Error())
		return
	}
	a.cmd, a.done = cmd, done
	go a.watch(cmd, done)
}

// watch reports, once, an inhibitor that ended by itself mid-turn.
func (a *keepAwake) watch(cmd *exec.Cmd, done chan struct{}) {
	<-done
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cmd != cmd {
		return // stopped
	}
	a.cmd, a.done = nil, nil
	if !a.exitReported {
		a.exitReported = true
		a.report(fmt.Sprintf("console: %s stopped keeping the machine awake (%v)", cmd.Path, cmd.ProcessState))
	}
}

func (a *keepAwake) stop() {
	a.mu.Lock()
	cmd, done := a.cmd, a.done
	a.cmd, a.done = nil, nil // watch: stopped, not ended
	a.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = cmd.Process.Kill() //nolint:errcheck // it may have ended (the host it watched)
	<-done
}
