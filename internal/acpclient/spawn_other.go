//go:build !unix

package acpclient

import "os/exec"

func isolate(*exec.Cmd) {}
