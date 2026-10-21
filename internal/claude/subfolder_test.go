package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// subfolder is the Claude launch directory rel inside the checkout, created,
// with its own Claude project store (the observer's encoding).
func (h *harness) subfolder(rel string) (dir, store string) {
	h.t.Helper()
	dir = filepath.Join(h.repo, rel)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		h.t.Fatal(err)
	}
	return dir, filepath.Join(h.home, "projects", nonAlphanumeric.ReplaceAllString(dir, "-"))
}

// hookFrom delivers a hook of a Claude started in dir, whose transcript is
// in store, and returns HandleHook's error (a refusal is an error).
func (h *harness) hookFrom(event, id, dir, store string, extra map[string]string) error {
	h.t.Helper()
	payload := map[string]string{"session_id": id, transcriptPathField: filepath.Join(store, id+".jsonl"), "cwd": dir, "hook_event_name": event, "prompt": "PRIVATE"}
	for k, v := range extra {
		payload[k] = v
	}
	data, err := json.Marshal(payload)
	if err != nil {
		h.t.Fatal(err)
	}
	return HandleHook(context.Background(), strings.NewReader(string(data)), h.env)
}

func (h *harness) mustHookFrom(event, id, dir, store string, extra map[string]string) {
	h.t.Helper()
	if err := h.hookFrom(event, id, dir, store, extra); err != nil {
		h.t.Fatalf("%s hook from %s: %v", event, dir, err)
	}
}

// Claude started in a folder inside the checkout keeps its transcript in
// that folder's project store: the session streams from there, with its
// subagents, and ends with its SessionEnd.
func TestSubfolderSessionStreams(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	dir, store := h.subfolder(filepath.Join("sub dir", ".claude"))
	const id = "sub"
	transcriptPath := filepath.Join(store, id+".jsonl")
	appendLine(t, transcriptPath)
	h.mustHookFrom(hookSessionStart, id, dir, store, nil)
	tr, s := h.startedOnce(id)
	if tr.CWD != h.repo || tr.Agent != AgentName {
		t.Fatalf("transcript = %+v", tr)
	}
	f, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil || string(data) != userLine {
		t.Fatalf("Open read %q, %v; want the subfolder store's transcript", data, err)
	}
	changedAfter(t, s, transcriptPath)
	h.mustHookFrom(hookUserPromptSubmit, id, dir, store, nil)
	changedAfter(t, s, transcriptPath)

	// A subagent, from an isolated worktree outside the checkout: its parent
	// transcript is the opted-in root's.
	agentPath := filepath.Join(store, id, "subagents", "agent-x1.jsonl")
	h.mustHookFrom(hookSubagentStart, id, t.TempDir(), store, map[string]string{agentIDField: "x1"})
	appendLine(t, agentPath)
	child, cs := h.startedOnce(id + ":agent:x1")
	if child.ParentSessionID != id {
		t.Fatalf("child = %+v", child)
	}
	changedAfter(t, cs, agentPath)
	h.mustHookFrom(hookSubagentStop, id, dir, store, map[string]string{agentIDField: "x1", agentTranscriptField: agentPath})

	h.mustHookFrom(hookSessionEnd, id, dir, store, nil)
	eventually(t, "Ended", func() bool { _, ended, _ := s.state(); return len(ended) == 1 })
	eventually(t, "the child Ended", func() bool { _, ended, _ := cs.state(); return len(ended) == 1 })
	h.stop()
	if n := h.startCount(id); n != 1 {
		t.Fatalf("started %d times, want 1", n)
	}
	if n := h.reports.count("Refused"); n != 0 {
		t.Fatalf("reports %v", h.reports.lines)
	}
}

// A hook from outside the checkout (a sibling whose name starts like the
// checkout's, or a path escaping it with ..) is refused, reported once per
// directory with what happened.
func TestHookOutsideCheckoutIsRefused(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	sibling := h.repo + "-other"
	escape := h.repo + string(filepath.Separator) + filepath.Join("..", "elsewhere")
	for _, dir := range []string{sibling, escape} {
		store := filepath.Join(h.home, "projects", nonAlphanumeric.ReplaceAllString(dir, "-"))
		appendLine(t, filepath.Join(store, "out.jsonl"))
		for range 2 {
			if err := h.hookFrom(hookSessionStart, "out", dir, store, nil); err == nil {
				t.Fatalf("a hook from %s was accepted", dir)
			}
		}
	}
	want := fmt.Sprintf("Refused a hook from %q: outside the checkout %q", sibling, h.repo)
	eventually(t, "the refusal report", func() bool { return h.reports.count(want) == 1 })
	eventually(t, "the .. refusal report", func() bool { return h.reports.count("outside the checkout") == 2 })
	h.stop()
	if n := h.reports.count("outside the checkout"); n != 2 {
		t.Fatalf("reports %v, want one per directory", h.reports.lines)
	}
	if n := h.reports.count("start Claude inside the checkout"); n != 2 {
		t.Fatalf("reports %v", h.reports.lines)
	}
	if n := h.startCount("out"); n != 0 {
		t.Fatalf("started %d times", n)
	}
}

// A subfolder's project store that is a symbolic link is refused (reported),
// and Run keeps going.
func TestSymlinkedSubfolderStoreIsRefused(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	dir, store := h.subfolder("linked")
	target := filepath.Join(t.TempDir(), "real")
	appendLine(t, filepath.Join(target, "l.jsonl"))
	if err := os.Symlink(target, store); err != nil {
		t.Fatal(err)
	}
	h.mustHookFrom(hookSessionStart, "l", dir, store, nil)
	h.mustHookFrom(hookUserPromptSubmit, "l", dir, store, nil)
	eventually(t, "the refusal", func() bool { return h.reports.count("Not streaming Claude sessions in") == 1 })
	// The observer still streams others.
	appendLine(t, h.transcript("ok"))
	h.hook(hookSessionStart, "ok", nil)
	h.startedOnce("ok")
	h.stop()
	if n := h.startCount("l"); n != 0 {
		t.Fatalf("a session in a symlinked store started %d times", n)
	}
	if n := h.reports.count("Not streaming Claude sessions in"); n != 1 {
		t.Fatalf("reports %v, want the refusal once", h.reports.lines)
	}
}

// A restarted observer restores a session of a subfolder from the hook
// state, from that subfolder's store.
func TestRestartRestoresSubfolderSession(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	statePath := filepath.Join(base, "claude-hooks.json")
	first := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	dir, store := first.subfolder("pkg")
	transcriptPath := filepath.Join(store, liveID+".jsonl")
	appendLine(t, transcriptPath)
	first.mustHookFrom(hookSessionStart, liveID, dir, store, nil)
	first.startedOnce(liveID)
	first.stop()
	if f := readHookState(t, statePath); !slices.Equal(f.Sessions, []string{liveID}) || f.Dirs[liveID] != dir {
		t.Fatalf("saved %+v, want %s in %s", f, liveID, dir)
	}

	second := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	tr, s := second.startedOnce(liveID) // no hook in this run
	f, err := tr.Open()
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	changedAfter(t, s, transcriptPath)
	second.mustHookFrom(hookSessionEnd, liveID, dir, store, nil)
	eventually(t, "Ended", func() bool { _, ended, _ := s.state(); return len(ended) == 1 })
}

// A saved directory outside the checkout is not restored.
func TestHookStateDirOutsideCheckoutIsDropped(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	statePath := filepath.Join(base, "claude-hooks.json")
	outside := filepath.Join(base, "elsewhere")
	data, err := json.Marshal(hookFile{Sessions: []string{"a", "b"}, Dirs: map[string]string{"a": outside, "b": filepath.Join(base, "my repo") + "/x/../../elsewhere"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(base, "claude-home", "projects", nonAlphanumeric.ReplaceAllString(outside, "-"))
	appendLine(t, filepath.Join(store, "a.jsonl"))
	appendLine(t, filepath.Join(store, "b.jsonl"))
	h := newHarnessAt(t, base, Config{HookState: statePath}, &fakeStarter{})
	h.stop()
	if n := h.startCount("a") + h.startCount("b"); n != 0 {
		t.Fatalf("restored a session outside the checkout (%d starts)", n)
	}
	if f := readHookState(t, statePath); len(f.Sessions) != 0 || len(f.Dirs) != 0 {
		t.Fatalf("saved %+v, want the invalid entries dropped", f)
	}
}

// At most maxProjectStores Claude project directories (the checkout root's
// included) are watched at once; past that, sessions in other folders are
// refused, reported once.
func TestProjectStoreBound(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	for i := range maxProjectStores + 1 {
		dir, store := h.subfolder(fmt.Sprintf("d%d", i))
		h.mustHookFrom(hookSessionStart, fmt.Sprintf("s%d", i), dir, store, nil)
	}
	// Folders already watched still take sessions.
	dir, store := h.subfolder("d0")
	h.mustHookFrom(hookSessionStart, "again", dir, store, nil)
	h.hook(hookSessionStart, "root", nil)
	h.stop()
	if n := h.reports.count("Claude project directories at once"); n != 1 {
		t.Fatalf("reports %v, want the bound reported once", h.reports.lines)
	}
	if n := h.reports.count("Streaming Claude session "); n != maxProjectStores-1+2 {
		t.Fatalf("%d sessions streamed, want %d", n, maxProjectStores+1)
	}
}
