//go:build !darwin && !linux

package console

import (
	"errors"
	"os/exec"
)

// awakeCommand: no inhibitor here yet (Windows: a follow-up).
func awakeCommand(string) *exec.Cmd { return nil }

func startAwake(*exec.Cmd) (chan struct{}, error) { return nil, errors.New("no inhibitor here") }

func killAwake(*exec.Cmd) {}
