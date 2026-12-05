package console

import (
	"os"
	"os/exec"
	"runtime"
	"syscall"
)

// awakeCommand is systemd-inhibit blocking idle and sleep while it runs.
// Its child is cat reading a pipe only this process writes (startAwake):
// whenever this process ends, however it ends, the kernel closes the pipe
// and cat ends at its EOF, so nothing of the inhibitor outlives the host.
func awakeCommand(agent string) *exec.Cmd {
	return exec.Command("systemd-inhibit", "--what=idle:sleep", "--mode=block", "--who=entire-stream", //nolint:noctx,gosec // our own arguments and the agent's name; stopped at the turn's end
		"--why="+agent+" is working", "cat")
}

// startAwake starts cmd in a process group of its own (killAwake ends its
// child with it) that dies with this process: Pdeathsig, from a goroutine
// locked to its thread, and a stdin pipe whose write end only this process
// holds.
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
			_ = w.Close()
			started <- err
			return
		}
		started <- nil
		_ = cmd.Wait() //nolint:errcheck // killed on purpose
		_ = w.Close()
		close(done)
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return done, nil
}

// killAwake ends the inhibitor's process group: systemd-inhibit and its cat.
func killAwake(cmd *exec.Cmd) {
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) //nolint:errcheck // it may have ended
}
