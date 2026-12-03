//go:build !unix

package agentrun

import "context"

// AncestorPID finds no ancestor here: the walk uses ps (unix only).
func AncestorPID(context.Context, func(args string) bool) int { return 0 }

// WindowPID finds no window here: it uses ps and lsof (unix only).
func WindowPID(context.Context, func(args string) bool, string) (int, error) {
	return 0, ErrNoWindow
}
