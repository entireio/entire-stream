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
	"time"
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
// Claude started with the first observer's ENTIRE_LIVE still delivers its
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
	// It leaves the hook state once its flush after Ended succeeded.
	eventually(t, "the session to leave the hook state", func() bool { return len(readHookState(t, statePath).Sessions) == 0 })
	if f := readHookState(t, statePath); f.Token == "" || f.Port == 0 {
		t.Fatalf("hook state after the end = %+v, want the endpoint", f)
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

// An ended session whose final flush failed (the server was down when the
// observer stopped) stays in the hook state, marked ended: the next run
// starts it, ends it at once and flushes it, so its tail and session.close
// are sent; then it leaves the hook state.
func TestEndedSessionIsClosedOnTheNextRun(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	statePath := filepath.Join(base, "claude-hooks.json")
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	first := newHarnessAt(t, base, Config{HookState: statePath, FinalFlush: 100 * time.Millisecond}, &fakeStarter{hang: hang})
	appendLine(t, first.transcript("s"))
	first.hook(hookSessionStart, "s", nil)
	first.startedOnce("s")
	first.hook(hookSessionEnd, "s", nil)
	first.stop()
	if f := readHookState(t, statePath); !slices.Equal(f.Sessions, []string{"s"}) || !slices.Equal(f.Ended, []string{"s"}) {
		t.Fatalf("saved %+v, want s kept, marked ended", f)
	}

	second := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	_, s := second.startedOnce("s")
	eventually(t, "Ended and flushed", func() bool { calls, _ := s.log(); return strings.HasPrefix(calls, "ended,flush") })
	eventually(t, "s to leave the hook state", func() bool { return len(readHookState(t, statePath).Sessions) == 0 })
	second.stop()
	if n := second.startCount("s"); n != 1 {
		t.Fatalf("started %d times, want 1", n)
	}
}

// A symbolic link where the hook state goes is refused (reported), and
// nothing is written through it.
func TestSymlinkedHookStateIsRefused(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(base, "tmp")); err != nil {
		t.Fatal(err)
	}
	h := newHarnessAt(t, base, Config{HookState: filepath.Join(base, "tmp", "claude-hooks.json")}, &fakeStarter{})
	h.stop()
	if h.reports.count("symbolic links are refused") == 0 {
		t.Errorf("reports %v, want the link refused", h.reports.lines)
	}
	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
		t.Errorf("wrote %v outside (%v)", entries, err)
	}
}
