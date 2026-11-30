//go:build !unix

package agentrun

import (
	"io"
	"os/exec"
)

type agentTTY struct{}

// startInTTY: no pseudo-terminal off Unix yet (ConPTY on Windows).
func startInTTY(*exec.Cmd, io.Reader, io.Writer) (*agentTTY, error) { return nil, errNotTerminal }

func (*agentTTY) Type(string) {}
func (*agentTTY) Close()      {}
