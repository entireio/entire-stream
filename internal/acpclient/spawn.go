package acpclient

import (
	"context"
	"io"
	"os"
	"os/exec"
	"time"
)

// Spawn starts an agent subprocess and returns a Conn over its stdio. The
// agent's stderr is passed through to ours. Close the Conn to end the agent
// (its stdin reaches EOF). The caller must not call cmd.Wait until
// <-conn.Done() has fired, because Wait closes the stdout pipe and
// StdoutPipe requires reads to finish first. On unix the agent runs in its own
// process group (so terminal Ctrl-C does not reach it) and cancelling ctx kills
// the whole group.
func Spawn(ctx context.Context, h Handler, name string, args ...string) (*Conn, *exec.Cmd, error) {
	return SpawnStderr(ctx, h, os.Stderr, name, args...)
}

// waitDelay bounds how long cmd.Wait waits, after the agent exited (or
// was killed), for its stderr to be copied: a child the agent left behind
// can hold the pipe open indefinitely.
const waitDelay = 2 * time.Second

// SpawnStderr is Spawn with the agent's stderr going to stderr.
func SpawnStderr(ctx context.Context, h Handler, stderr io.Writer, name string, args ...string) (*Conn, *exec.Cmd, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	isolate(cmd)
	cmd.Stderr = stderr
	cmd.WaitDelay = waitDelay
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
