//go:build !unix

package acpclient

import "os/exec"

func isolate(*exec.Cmd) {}

// KillGroup is a no-op where process groups aren't used.
func KillGroup(*exec.Cmd) {}
