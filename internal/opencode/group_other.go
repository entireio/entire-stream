//go:build !unix && !windows

package opencode

import "os/exec"

// ownGroup leaves cmd as it is where there are no process groups to choose.
func ownGroup(*exec.Cmd) {}
