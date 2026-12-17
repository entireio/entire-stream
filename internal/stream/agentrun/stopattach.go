package agentrun

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// AttachHolder is who Attach claims a session as, in its lock's record.
const AttachHolder = "entire stream attach"

// StopAttach stops the attach that streams session id (agent's) in the
// checkout repo, and waits up to wait for it to let the session go.
// closing closes the session's stream, as a first Ctrl-C on attach does
// (its close request: never left open by a second one); otherwise attach
// stops at once and leaves it open, to resume (SIGTERM). Only an attach is
// stopped: a launched run (`entire stream claude`) owns its agent, which a
// signal would stop too. The holder is who holds the session's lock now
// (livestream.HeldBy), never a record a crashed run left. A close the
// server didn't acknowledge (attach gave up its final flush) is an error:
// the stream is still open. opened is false after a close that came before
// attach opened any stream (it had sent nothing): nothing is open.
func StopAttach(repo, agent, id string, closing bool, wait time.Duration) (h livestream.Holder, opened bool, err error) {
	if other := sessionAgent(repo, id); other != "" && other != agent {
		return livestream.Holder{}, false, fmt.Errorf("session %s is %s's, not %s's: entire stream stop %s:%s", id, other, agent, other, id)
	}
	root, err := OpenStreams(repo)
	if errors.Is(err, fs.ErrNotExist) {
		return livestream.Holder{}, false, fmt.Errorf("session %s:%s is not being streamed in this checkout", agent, id)
	}
	if err != nil {
		return livestream.Holder{}, false, err
	}
	defer root.Close()
	h, held := settledHolder(root, id)
	switch {
	case !held:
		return h, false, fmt.Errorf("session %s:%s is not being streamed in this checkout", agent, id)
	case h.Command != AttachHolder:
		return h, false, fmt.Errorf("session %s:%s is streamed by `%s` (pid %d), not by attach: stop it there (Ctrl-C there closes its stream)", agent, id, h.Command, h.PID)
	}
	if err := signalAttach(h.PID, closing); err != nil {
		return h, false, err
	}
	// Done once attach has let the session go: the lock free (a process
	// that exited lets go even before it is reaped). A claim meanwhile
	// waits out the probe (livestream.claimLock).
	for deadline := time.Now().Add(wait); stillHolding(root, id, h.PID); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			return h, false, fmt.Errorf("the attach streaming session %s:%s (pid %d) is still running after %v", agent, id, h.PID, wait)
		}
	}
	if !closing {
		return h, true, nil
	}
	saved, err := livestream.ReadSaved(root)
	if err != nil {
		return h, true, nil // attach has exited; an unreadable state can't tell more
	}
	opened, err = closeOutcome(saved, agent, id, h.PID)
	return h, opened, err
}

// closeOutcome is how a close of session id by the attach pid ended, by its
// saved stream: closed by the server; still open (an error); or never
// opened (no saved stream: the close came before attach sent anything).
func closeOutcome(saved map[string]livestream.Saved, agent, id string, pid int) (opened bool, err error) {
	s, ok := saved[id]
	switch {
	case !ok:
		return false, nil
	case !s.Closed:
		return true, fmt.Errorf("the attach (pid %d) has exited, but session %s:%s's stream is still open: the server didn't acknowledge its close in time (see %s); 'entire stream attach %s:%s' resumes it", pid, agent, id, filepath.Join(LogsDir, agent+"-"+id+".log"), agent, id)
	}
	return true, nil
}

// stillHolding is whether process pid still holds session id's lock.
func stillHolding(root *os.Root, id string, pid int) bool {
	h, held := livestream.HeldBy(root, id)
	return held && h.PID == pid
}

// holderSettle is how long a holder's record must hold still before stop
// signals it: a new holder writes its own within an instant of taking the
// lock, until which the record a crashed one left is still there.
const holderSettle = 100 * time.Millisecond

// settledHolder is session id's holder (livestream.HeldBy) once its record
// has held still for holderSettle while the lock is held, so that a stale
// record a new holder is about to replace names no one to signal.
func settledHolder(root *os.Root, id string) (livestream.Holder, bool) {
	h, held := livestream.HeldBy(root, id)
	for range 5 {
		if !held {
			return h, false
		}
		time.Sleep(holderSettle)
		again, still := livestream.HeldBy(root, id)
		if still && again == h {
			return h, true
		}
		h, held = again, still
	}
	return h, false
}

// sessionAgent is the agent whose log for session id is in repo's logs
// (`<agent>-<id>.log`): the one that streamed it; "" when none is, or more.
func sessionAgent(repo, id string) string {
	matches, err := filepath.Glob(filepath.Join(repo, LogsDir, "*-"+id+".log"))
	if err != nil || len(matches) != 1 {
		return ""
	}
	return strings.TrimSuffix(filepath.Base(matches[0]), "-"+id+".log")
}
