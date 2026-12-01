package agentrun

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
)

// Detach starts bin with args in dir as a background follow, out of the
// terminal's reach (detached: Ctrl-C, a closed terminal and the `entire`
// that ran this process don't stop it), with env added to this process's
// environment and no stdin, stdout or stderr: it writes its session's log.
// It returns the process's pid; nothing waits for it.
func Detach(ctx context.Context, bin string, args []string, dir string, env []string) (int, error) {
	// WithoutCancel: it outlives this run, whose end must not stop it.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), bin, args...) //nolint:gosec // this program, re-run by its own command
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	cmd.SysProcAttr = detached()
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("start the background stream: %w", err)
	}
	pid := cmd.Process.Pid
	_ = cmd.Process.Release() //nolint:errcheck // nothing waits for it
	return pid, nil
}

// FollowConfig is what Follow needs.
type FollowConfig struct {
	Follow func(ctx context.Context, end <-chan struct{}) error // as LaunchConfig's
	Status *Status
	Log    string // the session's status log
}

// Follow follows a session whose agent has exited already (a background
// follow that Detach started), without launching anything: c.Follow's end
// is closed from the start. A SIGTERM or SIGINT stops it at once, leaving
// the stream open; a SIGHUP is ignored (no terminal is left to close).
func Follow(ctx context.Context, c FollowConfig) error {
	if err := c.Status.toLog(c.Log); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	signal.Ignore(syscall.SIGHUP)
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	end := make(chan struct{})
	close(end)
	err := c.Follow(ctx, end)
	if ctx.Err() != nil {
		c.Status.Line("signalled: stopped streaming, the stream stays open; the next run resumes it")
	}
	return err
}
