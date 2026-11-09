//go:build windows

package selfupdate

import (
	"syscall"
	"testing"
)

func checkDetached(t *testing.T, attr *syscall.SysProcAttr) {
	t.Helper()
	const want = syscall.CREATE_NEW_PROCESS_GROUP | detachedProcess
	if attr == nil || attr.CreationFlags&want != want {
		t.Error("upgrade not detached from the console (CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS)")
	}
}
