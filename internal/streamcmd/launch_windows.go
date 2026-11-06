package streamcmd

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

// prepareAgent makes cmd run a batch file agent (pi.cmd, cursor-agent.cmd)
// through cmd.exe with each argument passed unchanged, or fails when one
// can't be (batchCommandLine). Go would otherwise leave its command line to
// cmd.exe's parsing, which splits, expands and runs parts of arguments.
func prepareAgent(cmd *exec.Cmd) error {
	if !batchFile(cmd.Path) {
		return nil
	}
	line, err := batchCommandLine(cmd.Path, cmd.Args[1:])
	if err != nil {
		return err
	}
	root := os.Getenv("SystemRoot")
	if root == "" {
		root = `C:\Windows`
	}
	cmd.Path = filepath.Join(root, "System32", "cmd.exe")
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: line}
	return nil
}
