//go:build !windows

package agentrun

import (
	"errors"
	"os"
)

// lockHeld reports whether err, lockDir's failure to create the lock, means
// another run holds it (worth waiting for).
func lockHeld(err error) bool { return errors.Is(err, os.ErrExist) }
