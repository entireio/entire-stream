package agentrun

import (
	"os/exec"
	"runtime"
	"syscall"
)

// StartAgent starts the console's agent in a process group of its own,
// so that it dies with this process: from a goroutine locked to its OS
// thread for the agent's whole life, with Pdeathsig (which fires when the
// starting thread exits, not the process). It returns the agent's Wait's
// result once it exits.
func StartAgent(cmd *exec.Cmd) (<-chan error, error) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
	started := make(chan error, 1)
	exited := make(chan error, 1)
	go func() {
		runtime.LockOSThread() // never unlocked: the thread ends with this goroutine, after the agent
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		err := cmd.Wait()
		stopLeftovers(cmd.Process.Pid)
		exited <- err
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	startWatcher(cmd.Process.Pid) // Pdeathsig ends the agent; the watcher, what it started
	return exited, nil
}
