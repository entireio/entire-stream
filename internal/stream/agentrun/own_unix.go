//go:build unix

package agentrun

import "syscall"

// keepReadyPipe marks the ready pipe close-on-exec: the processes this run
// starts before it reports (git, entire) don't hold it open.
func keepReadyPipe() { syscall.CloseOnExec(ownReadyFD) }
