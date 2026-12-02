package agentrun

import (
	"os/exec"
	"runtime"
	"syscall"
)

// awakeCommand is systemd-inhibit blocking idle and sleep while it runs.
func awakeCommand(agent string) *exec.Cmd {
	return exec.Command("systemd-inhibit", "--what=idle:sleep", "--mode=block", "--who=entire-stream", //nolint:noctx,gosec // our own arguments; stopped at the turn's end
		"--why="+agent+" is working", "sleep", "infinity")
}

// startAwake starts cmd in a process group of its own (killAwake ends its
// child, sleep, with it) so that it dies with this process: Pdeathsig fires
// when the starting thread exits, so a goroutine locked to its thread
// starts it and waits for it.
func startAwake(cmd *exec.Cmd) (chan struct{}, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGTERM}
	started := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		runtime.LockOSThread() // never unlocked: the thread ends with the inhibitor
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		_ = cmd.Wait() //nolint:errcheck // killed on purpose
		close(done)
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return done, nil
}

// killAwake ends the inhibitor's process group: systemd-inhibit and the
// sleep it runs, which a kill of systemd-inhibit alone would leave behind.
func killAwake(cmd *exec.Cmd) {
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) //nolint:errcheck // it may have ended (the host it watched)
}
