package acpclient

import (
	"context"
	"os"
	"os/exec"
)

// Spawn starts an agent subprocess and returns a Conn over its stdio. The
// agent's stderr is passed through to ours. Close the Conn to end the agent
// (its stdin reaches EOF); the caller should then Wait on the returned Cmd.
func Spawn(ctx context.Context, h Handler, name string, args ...string) (*Conn, *exec.Cmd, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	return New(stdout, stdin, h), cmd, nil
}
