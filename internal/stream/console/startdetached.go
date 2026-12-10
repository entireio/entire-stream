package console

import (
	"os/exec"
	"syscall"
)

// startWithFallback starts a command made by newCmd under attrs[0]; when
// that fails in a way retry says the next attributes may avoid, it makes a
// fresh command (an exec.Cmd that was started, even unsuccessfully, answers
// "already started" to every later Start) and starts it under the next. It
// returns the command that started, or the last attempt's error.
func startWithFallback(newCmd func() *exec.Cmd, attrs []*syscall.SysProcAttr, retry func(error) bool) (*exec.Cmd, error) {
	var err error
	for i, a := range attrs {
		cmd := newCmd()
		cmd.SysProcAttr = a
		if err = cmd.Start(); err == nil {
			return cmd, nil
		}
		if i == len(attrs)-1 || !retry(err) {
			break
		}
	}
	return nil, err //nolint:wrapcheck // the caller says what failed to start
}
