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
