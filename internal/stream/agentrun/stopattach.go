package agentrun

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// AttachHolder is who Attach claims a session as, in its lock's record.
const AttachHolder = "entire stream attach"

// StopAttach stops the attach that streams session id in the checkout
// repo, and waits up to wait for it to let the session go. closing closes the session's
// stream, as a first Ctrl-C on attach does (SIGINT); otherwise attach stops
// at once and leaves it open, to resume (SIGTERM). Only an attach is
// stopped: a launched run (`entire stream claude`) owns its agent, which a
// signal would stop too. The holder is who holds the session's lock now
// (livestream.HeldBy), never a record a crashed run left.
func StopAttach(repo, id string, closing bool, wait time.Duration) (livestream.Holder, error) {
	root, err := OpenStreams(repo)
	if errors.Is(err, fs.ErrNotExist) {
		return livestream.Holder{}, fmt.Errorf("session %s is not being streamed in this checkout", id)
	}
	if err != nil {
		return livestream.Holder{}, err
	}
	defer root.Close()
	h, held := livestream.HeldBy(root, id)
	switch {
	case !held:
		return h, fmt.Errorf("session %s is not being streamed in this checkout", id)
	case h.Command != AttachHolder:
		return h, fmt.Errorf("session %s is streamed by `%s` (pid %d), not by attach: stop it there (Ctrl-C there closes its stream)", id, h.Command, h.PID)
	}
	if err := signalAttach(h.PID, closing); err != nil {
		return h, err
	}
	// Done once the lock is free: attach has let the session go (a process
	// that exited lets go even before it is reaped).
	for deadline := time.Now().Add(wait); stillHeld(root, id, h.PID); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			return h, fmt.Errorf("the attach streaming session %s (pid %d) is still running after %v", id, h.PID, wait)
		}
	}
	return h, nil
}

// stillHeld is whether process pid still holds session id's lock.
func stillHeld(root *os.Root, id string, pid int) bool {
	h, held := livestream.HeldBy(root, id)
	return held && h.PID == pid
}
