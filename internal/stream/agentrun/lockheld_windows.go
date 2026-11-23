package agentrun

import (
	"errors"
	"os"
)

// lockHeld reports whether err, lockDir's failure to create the lock, means
// another run holds it (worth waiting for). On Windows a lock being removed
// also refuses a create for a moment (access denied while its deletion is
// pending).
func lockHeld(err error) bool {
	return errors.Is(err, os.ErrExist) || errors.Is(err, os.ErrPermission)
}
