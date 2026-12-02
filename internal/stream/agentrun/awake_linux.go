package agentrun

import (
	"os"
	"os/exec"
	"runtime"
	"syscall"
)

// awakeCommand is systemd-inhibit blocking idle and sleep while it runs.
// Its child is cat reading a pipe only this process writes (startAwake):
// whenever this process ends, however it ends, the kernel closes the
// pipe and cat ends at its EOF, so nothing of the inhibitor outlives the
// host. (sleep infinity would: it gets no signal when its parent dies.)
func awakeCommand(agent string) *exec.Cmd {
	return exec.Command("systemd-inhibit", "--what=idle:sleep", "--mode=block", "--who=entire-stream", //nolint:noctx,gosec // our own arguments; stopped at the turn's end
		"--why="+agent+" is working", "cat")
}

// startAwake starts cmd in a process group of its own (killAwake ends its
// child with it) so that it dies with this process: Pdeathsig fires when
// the starting thread exits, so a goroutine locked to its thread starts it
// and waits for it. Its stdin is a pipe whose write end only this process
// holds, which ends its child, cat, if this process dies.
func startAwake(cmd *exec.Cmd) (chan struct{}, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err //nolint:wrapcheck // keepAwake says what failed
	}
	cmd.Stdin = r
	started := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		runtime.LockOSThread() // never unlocked: the thread ends with the inhibitor
		err := cmd.Start()
		_ = r.Close() // the child has its copy
		if err != nil {
			_ = w.Close() // nothing reads it
			started <- err
			return
		}
		started <- nil
		_ = cmd.Wait() //nolint:errcheck // killed on purpose
		_ = w.Close()  // its reader ended
		close(done)
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return done, nil
}

// killAwake ends the inhibitor's process group: systemd-inhibit and the
// cat it runs, which a kill of systemd-inhibit alone would leave behind
// until the host ends.
func killAwake(cmd *exec.Cmd) {
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) //nolint:errcheck // it may have ended (the host it watched)
}
