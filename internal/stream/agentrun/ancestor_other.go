//go:build !unix

package agentrun

import (
	"context"
	"errors"
)

// AncestorPID finds no ancestor here: the walk uses ps (unix only).
func AncestorPID(context.Context, func(args string) bool) int { return 0 }

// WindowPID finds no window here: it uses ps and lsof (unix only).
func WindowPID(context.Context, func(args string) bool, string) (int, error) {
	return 0, ErrNoWindow
}

// ProcessExe finds no executable here: it uses /proc or lsof (unix only).
func ProcessExe(context.Context, int) (string, error) {
	return "", errors.New("finding a process's executable is unix only")
}

// ProcessArgs has no command line here: it takes ps.
func ProcessArgs(context.Context, int) (string, error) {
	return "", errors.New("reading a process's command line is unix only")
}

// ProcessDir has no folder here: it uses /proc or lsof (unix only).
func ProcessDir(context.Context, int) (string, error) {
	return "", errors.New("reading a process's folder is unix only")
}

// ProcessStart has no start time here: it takes ps.
func ProcessStart(context.Context, int) (int64, error) {
	return 0, errors.New("reading a process's start is unix only")
}

// HasTerminal can't tell here: it takes ps.
func HasTerminal(context.Context, int) (bool, error) {
	return false, errors.New("reading a process's terminal is unix only")
}
