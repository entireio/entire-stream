//go:build !unix && !windows

package selfupdate

import (
	"syscall"
	"testing"
)

func checkDetached(*testing.T, *syscall.SysProcAttr) {}
