//go:build unix

package console

import (
	"errors"
	"os"
	"syscall"
	"time"
)

// leftoverWait is how long what the agent left in its group gets to stop
// after SIGTERM before SIGKILL.
const leftoverWait = 5 * time.Second

// stopLeftovers stops what the agent left in its process group pgid once it
// exited: SIGTERM, then SIGKILL to whatever is still there.
func stopLeftovers(pgid int) {
	if syscall.Kill(-pgid, syscall.SIGTERM) != nil {
		return // nothing left (ESRCH)
	}
	for deadline := time.Now().Add(leftoverWait); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if syscall.Kill(-pgid, 0) != nil {
			return
		}
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL) //nolint:errcheck // gone meanwhile (ESRCH) is as good
}

// StopAgent sends SIGTERM to the agent's process group.
func StopAgent(p *os.Process) error {
	if err := syscall.Kill(-p.Pid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err //nolint:wrapcheck // the driver says what failed
	}
	return nil
}

// KillAgent sends SIGKILL to the agent's process group: StopAgent's SIGTERM
// was not enough.
func KillAgent(p *os.Process) error {
	if err := syscall.Kill(-p.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err //nolint:wrapcheck // as above
	}
	return nil
}
