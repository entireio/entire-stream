//go:build !unix

package codex

import "os/exec"

// ownProcessGroup does nothing where process groups don't exist.
func ownProcessGroup(*exec.Cmd) {}
