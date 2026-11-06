//go:build !unix

package streamcmd

import "os"

// holdLog does nothing here: the standard library has no file lock on these
// systems (Windows among them), so removeIdleLog never removes a log.
func holdLog(*os.File) error { return nil }

// removeIdleLog keeps every log here: without a lock it can't tell a log a
// run is writing, so session logs pile up on these systems.
func removeIdleLog(*os.Root, string) {}
