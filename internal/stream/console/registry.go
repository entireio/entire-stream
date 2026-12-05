package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/localfs"
)

// The registry of this user's running hosts, one file each in the per-user
// folder's hosts/ (<socket's name>.json): what `entire stream <agent>:<id> --console`
// reattaches to, from any folder.

// hostEntry is a running host, as its registry file says.
type hostEntry struct {
	Session  string    `json:"session"`
	Program  string    `json:"program"` // "claude": the reference's prefix
	Checkout string    `json:"checkout"`
	Socket   string    `json:"socket"`
	PID      int       `json:"pid"`
	Machine  string    `json:"machine"`
	Started  time.Time `json:"started"`
	Log      string    `json:"log,omitempty"` // the session's status log: what its end says was delivered
}

// maxEntryBytes bounds a registry file read.
const maxEntryBytes = 64 << 10

func entryName(session string) string {
	return strings.TrimSuffix(filepath.Base(socketPath("", session)), ".sock") + ".json"
}

// hostsDir opens the registry's folder, created 0700 in the per-user
// folder runDir checked; a lookup (create false) creates neither, and fails
// without them.
func hostsDir(create bool) (*os.Root, error) {
	if !create {
		dir, err := existingRunDir()
		if err != nil {
			return nil, err
		}
		root, err := os.OpenRoot(filepath.Join(dir, "hosts"))
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", filepath.Join(dir, "hosts"), err)
		}
		return root, nil
	}
	dir, err := runDir()
	if err != nil {
		return nil, err
	}
	hosts := filepath.Join(dir, "hosts")
	if err := os.Mkdir(hosts, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("create %s: %w", hosts, err)
	}
	root, err := os.OpenRoot(hosts)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", hosts, err)
	}
	return root, nil
}

// registerHost writes (or rewrites) e's entry.
func registerHost(e hostEntry) error {
	root, err := hostsDir(true)
	if err != nil {
		return err
	}
	defer root.Close()
	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode the host's entry: %w", err)
	}
	return localfs.WriteAtomic(root, entryName(e.Session), data, 0o600) //nolint:wrapcheck // the caller says what
}

// unregisterHost removes session's entry.
func unregisterHost(session string) {
	if root, err := hostsDir(false); err == nil {
		_ = root.Remove(entryName(session)) //nolint:errcheck // gone already is as good
		_ = root.Close()
	}
}

// findHost is session's running host on this machine, if any: its entry's
// process runs and a host holds its socket's lock (a pid reused by another
// process is no host). It only reads: an entry whose host is gone (it
// crashed) is left for the session's next host, which replaces it and
// takes it as a sign its previous host ran here (hostRanHere).
func findHost(session string) (hostEntry, bool) {
	root, err := hostsDir(false)
	if err != nil {
		return hostEntry{}, false
	}
	defer root.Close()
	data, err := localfs.Read(root, entryName(session), maxEntryBytes)
	var e hostEntry
	if err != nil || json.Unmarshal(data, &e) != nil || e.Session != session || !processRunning(e.PID) || !socketHeld(e.Socket) {
		return hostEntry{}, false
	}
	return e, true
}

// leaveRegistry is a host's leaving: its entry is removed, unless keep (a
// host that found its previous host's traces here and never took the
// session over leaves its own, so the next one still waits for the crashed
// host instead of being refused at once).
func leaveRegistry(session string, keep bool) {
	if !keep {
		unregisterHost(session)
	}
}

// hostRanHere reports whether a host of session ran on this machine and did
// not end as a host does: its socket or its registry entry is still there
// (a host that ends removes both). A new host reads it before it takes the
// socket, whose stale file it then removes.
func hostRanHere(session string) bool {
	dir, err := existingRunDir()
	if err != nil {
		return false
	}
	for _, p := range []string{socketPath(dir, session), filepath.Join(dir, "hosts", entryName(session))} {
		if _, err := os.Lstat(p); err == nil {
			return true
		}
	}
	return false
}

// HostRunsHere reports whether session's console host runs on this machine.
// It creates and removes nothing: `entire stream list` asks it too.
func HostRunsHere(session string) bool {
	_, ok := findHost(session)
	return ok
}

// Reattach attaches this terminal to session's host when it runs on this
// machine (attached false when none does, or it is gone after all: the
// caller starts the session itself). It returns as Attach does; a terminal
// that detached returns nil.
func Reattach(ctx context.Context, n Names, session string, in io.Reader, out io.Writer) (attached bool, err error) {
	e, ok := findHost(session)
	if !ok {
		return false, nil
	}
	conn, err := dialHost(ctx, e.Socket)
	if err != nil && nobodyListens(err) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	defer conn.Close()
	sig, stop := notifyTerminal()
	defer stop()
	ended, err := runView(n.Program, session, conn, in, out, sig, true)
	if ended && e.Log != "" { // the host finishes streaming as the session ends
		printDelivery(out, awaitPID(e.PID, sig.interrupts, hostFinishWait, pidPoll), e.Log, e.PID)
	}
	return true, err
}

// pidPoll is how often awaitPID looks for the host's process.
const pidPoll = 100 * time.Millisecond

// awaitPID is awaitHost for a host this command didn't start: it waits for
// process pid to be gone, at most wait, or until the person's Ctrl-C.
func awaitPID(pid int, interrupts <-chan os.Signal, wait, poll time.Duration) finish {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for processRunning(pid) {
		select {
		case <-interrupts:
			return finishInterrupted
		case <-timer.C:
			return finishTimedOut
		case <-tick.C:
		}
	}
	return finishExited
}
