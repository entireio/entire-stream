package console

import (
	"encoding/json"
	"errors"
	"fmt"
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
// process is no host).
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

// HostRunsHere reports whether session's console host runs on this machine.
// It creates and removes nothing: `entire stream list` asks it too.
func HostRunsHere(session string) bool {
	_, ok := findHost(session)
	return ok
}
