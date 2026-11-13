//go:build !windows

package agentrun

import "os/exec"

// prepareAgent leaves cmd as it is: only Windows runs batch files through a
// shell.
func prepareAgent(*exec.Cmd) error { return nil }
