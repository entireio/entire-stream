package agentrun

import (
	"context"
	"fmt"
	"os"
	"os/exec"
)

// Detach starts bin with args in dir as a background run, out of the
// terminal's reach (detached: Ctrl-C, a closed terminal and whoever ran
// this process don't stop it), with env as its whole environment, extra as
// its files from fd 3 on, and no stdin, stdout or stderr: it writes its
// session's log. It returns the process's pid; nothing waits for it.
func Detach(ctx context.Context, bin string, args []string, dir string, env []string, extra []*os.File) (int, error) {
	// WithoutCancel: it outlives this run, whose end must not stop it.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), bin, args...) //nolint:gosec // this program, re-run by its own command
	cmd.Dir = dir
	cmd.Env = env
	cmd.ExtraFiles = extra
	cmd.SysProcAttr = detached()
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("start the background stream: %w", err)
	}
	pid := cmd.Process.Pid
	_ = cmd.Process.Release() //nolint:errcheck // nothing waits for it
	return pid, nil
}
