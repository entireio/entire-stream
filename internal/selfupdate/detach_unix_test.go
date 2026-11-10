//go:build unix

package selfupdate

import (
	"syscall"
	"testing"
)

func checkDetached(t *testing.T, attr *syscall.SysProcAttr) {
	t.Helper()
	if attr == nil || !attr.Setsid {
		t.Error("upgrade not in its own session (Setsid)")
	}
}
