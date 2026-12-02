package agentrun

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// HostEntry is a running console host on this machine, as its registry
// file (<RunDir>/hosts/<hash>.json) says.
type HostEntry struct {
	Session   string    `json:"session"`
	Agent     string    `json:"agent"`   // "Claude"
	Program   string    `json:"program"` // "claude": the reference's prefix
	Checkout  string    `json:"checkout"`
	Socket    string    `json:"socket"`
	PID       int       `json:"pid"`
	Machine   string    `json:"machine"`
	Started   time.Time `json:"started"`
	Terminals int       `json:"terminals"`
}

// Ref is the entry's session reference: entire stream <Ref> reattaches.
func (e HostEntry) Ref() string { return e.Program + ":" + e.Session }

func hostFile(session string) string {
	return strings.TrimSuffix(filepath.Base(SocketPath("", session)), ".sock") + ".json"
}

func hostsDir() (string, error) {
	dir, err := RunDir()
	if err != nil {
		return "", err
	}
	hosts := filepath.Join(dir, "hosts")
	if err := os.Mkdir(hosts, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("create %s: %w", hosts, err)
	}
	return hosts, nil
}

// RegisterHost writes (or rewrites) e's entry.
func RegisterHost(e HostEntry) error {
	dir, err := hostsDir()
	if err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode the host entry: %w", err)
	}
	tmp := filepath.Join(dir, hostFile(e.Session)+".tmp")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("register the host: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, hostFile(e.Session))); err != nil {
		return fmt.Errorf("register the host: %w", err)
	}
	return nil
}

// UnregisterHost removes session's entry.
func UnregisterHost(session string) {
	if dir, err := hostsDir(); err == nil {
		_ = os.Remove(filepath.Join(dir, hostFile(session))) // gone already is fine
	}
}

// Hosts lists the running hosts, newest first; an entry whose process or
// socket is gone (a host that crashed), or whose socket isn't in the
// per-user folder (never dialed), is removed.
func Hosts() ([]HostEntry, error) {
	dir, err := hostsDir()
	if err != nil {
		return nil, err
	}
	names, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}
	var out []HostEntry
	for _, n := range names {
		if !strings.HasSuffix(n.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, n.Name())
		data, err := os.ReadFile(path) //nolint:gosec // an entry of the per-user folder RunDir checked
		var e HostEntry
		if err != nil || json.Unmarshal(data, &e) != nil {
			continue
		}
		if _, serr := os.Stat(e.Socket); !processRunning(e.PID) || serr != nil || filepath.Dir(e.Socket) != filepath.Dir(dir) {
			_ = os.Remove(path) // stale
			continue
		}
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b HostEntry) int { return b.Started.Compare(a.Started) })
	return out, nil
}

// FindHost is session's running host, if any.
func FindHost(session string) (HostEntry, bool) {
	hosts, err := Hosts()
	if err != nil {
		return HostEntry{}, false
	}
	i := slices.IndexFunc(hosts, func(e HostEntry) bool { return e.Session == session })
	if i < 0 {
		return HostEntry{}, false
	}
	return hosts[i], true
}

// otherHostRunning reports whether a host of session other than this
// process runs on this machine: a host registers itself before it
// connects, so its own entry says nothing about another.
func otherHostRunning(session string) bool {
	e, ok := FindHost(session)
	return ok && e.PID != os.Getpid()
}
