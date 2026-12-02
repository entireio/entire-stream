package agentrun

import (
	"os"
	"os/exec"
	"strconv"
)

// awakeCommand is caffeinate keeping idle sleep away while this process
// runs (-w: it ends by itself if the host dies).
func awakeCommand(string) *exec.Cmd {
	return exec.Command("caffeinate", "-i", "-w", strconv.Itoa(os.Getpid())) //nolint:noctx,gosec // our own pid; stopped at the turn's end
}

func startAwake(cmd *exec.Cmd) (chan struct{}, error) {
	if err := cmd.Start(); err != nil {
		return nil, err //nolint:wrapcheck // keepAwake says what failed
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }() //nolint:errcheck // killed on purpose
	return done, nil
}

// killAwake ends caffeinate (it runs no child).
func killAwake(cmd *exec.Cmd) {
	_ = cmd.Process.Kill() //nolint:errcheck // it may have ended (the host it watched)
}
