package claude

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const liveID = "live"

// readHookState reads the hook state file a harness wrote.
func readHookState(t *testing.T, path string) hookFile {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("hook state mode %v, want 0600", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var f hookFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// activeCounts records what Config.Active reports.
type activeCounts struct {
	mu sync.Mutex
	ns []int
}

func (a *activeCounts) add(n int) { a.mu.Lock(); a.ns = append(a.ns, n); a.mu.Unlock() }

func (a *activeCounts) last() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.ns) == 0 {
		return -1
	}
	return a.ns[len(a.ns)-1]
}

// A restarted observer listens on the same port with the same token: a
// Claude started with the first observer's ENTIRE_STREAM still delivers its
// hooks, SessionEnd included.
func TestRestartKeepsTheHookEndpoint(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	statePath := filepath.Join(base, "state", "claude-hooks.json")
	active := &activeCounts{}
	first := newHarnessAt(t, base, Config{HookState: statePath, Active: active.add}, &fakeStarter{})
	appendLine(t, first.transcript("s"))
	first.hook(hookSessionStart, "s", nil)
	first.startedOnce("s")
	eventually(t, "one active session", func() bool { return active.last() == 1 })
	first.stop() // the observer dies while Claude runs: no SessionEnd

	second := newHarnessAt(t, base, Config{HookState: statePath, Active: active.add}, &fakeStarter{})
	if second.env != first.env {
		t.Fatalf("restarted endpoint %q, want the saved %q", second.env, first.env)
	}
	second.env = first.env // the running Claude's stale value
	_, s := second.startedOnce("s")
	second.hook(hookSessionEnd, "s", nil)
	eventually(t, "Ended after the restart", func() bool { _, ended, _ := s.state(); return len(ended) == 1 })
	if f := readHookState(t, statePath); len(f.Sessions) != 0 || f.Token == "" || f.Port == 0 {
		t.Fatalf("hook state after the end = %+v, want no sessions and the endpoint", f)
	}
	if n := active.last(); n != 0 {
		t.Fatalf("active = %d after SessionEnd, want 0", n)
	}
}

// When the saved port is taken the observer listens on a new one with the
// same token, and says that running Claude sessions can't reach it.
func TestTakenPortKeepsTheToken(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	statePath := filepath.Join(base, "claude-hooks.json")
	taken := listenLoopback(t)
	defer taken.Close()
	addr, ok := taken.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatal("not a TCP listener")
	}
	port := addr.Port
	token := strings.Repeat("ab", 32)
	data, err := json.Marshal(hookFile{Port: port, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	h := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	raw, gotToken, _ := strings.Cut(h.env, "#")
	if gotToken != token || strings.Contains(raw, ":"+strconv.Itoa(port)+"/") {
		t.Fatalf("endpoint %q: want a new port and the saved token", h.env)
	}
	if h.reports.count("is taken") != 1 {
		t.Fatalf("reports = %v", h.reports.lines)
	}
	if f := readHookState(t, statePath); f.Token != token || f.Port == port {
		t.Fatalf("saved %+v, want the new port and the same token", f)
	}
	// The new endpoint works.
	appendLine(t, h.transcript("s"))
	h.hook(hookSessionStart, "s", nil)
	h.startedOnce("s")
}

// Sessions opted in before a restart stream again without a new hook, from
// their file writes; ended ones are not opted in again.
func TestRestoredSessionsStreamOnWrites(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	statePath := filepath.Join(base, "claude-hooks.json")
	first := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	for _, id := range []string{liveID, "done"} {
		appendLine(t, first.transcript(id))
		first.hook(hookSessionStart, id, nil)
	}
	appendLine(t, first.agentTranscript(liveID, "x1"))
	first.startedOnce(liveID + ":agent:x1")
	_, done := first.startedOnce("done")
	first.hook(hookSessionEnd, "done", nil)
	eventually(t, "done Ended", func() bool { _, ended, _ := done.state(); return len(ended) == 1 })
	first.stop()
	if f := readHookState(t, statePath); !slices.Equal(f.Sessions, []string{liveID}) {
		t.Fatalf("saved sessions %v, want [live]", f.Sessions)
	}

	second := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	_, live := second.startedOnce(liveID) // no hook in this run
	second.startedOnce(liveID + ":agent:x1")
	changedAfter(t, live, second.transcript(liveID))
	appendLine(t, second.transcript("done"))
	changedAfter(t, live, second.transcript(liveID)) // the write to done was handled before
	if n := second.startCount("done"); n != 0 {
		t.Fatalf("an ended session started %d times after the restart", n)
	}
}
