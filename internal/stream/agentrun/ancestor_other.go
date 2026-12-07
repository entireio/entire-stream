//go:build !unix

package agentrun

import (
	"context"
	"errors"
)

// AncestorPID finds no ancestor here: the walk uses ps (unix only).
func AncestorPID(context.Context, func(args string) bool) int { return 0 }

// ProcessArgs has no command line here: it takes ps.
func ProcessArgs(context.Context, int) (string, error) {
	return "", errors.New("reading a process's command line is unix only")
}

// ProcessStart has no start time here: it takes ps.
func ProcessStart(context.Context, int) (int64, error) {
	return 0, errors.New("reading a process's start is unix only")
}
