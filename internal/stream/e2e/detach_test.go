//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// /detach leaves the session running in its host; `entire stream
// claude:<id>` reattaches from any folder, with what the session showed so
// far, and /exit there ends it.
func TestConsoleDetachAndReattach(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "answered"}}}})
	a := r.start("claude", "--console")
	a.see(startNotice)
	a.send("first")
	a.see("answered")
	id := r.sessionID()
	r.waitKind(id, "host.online") // registered once the transcript opened the session
	a.send("/detach")
	if code := a.exit(); code != 0 {
		t.Fatalf("detach: exit %d; printed:\n%s", code, a.out)
	}
	a.see("Detached: the session keeps running; `entire stream claude:" + id + "` reattaches.")
	if _, _, online := r.model.Host(id); !online {
		t.Fatal("the host went offline when its terminal detached")
	}
	// list marks it a console session, and says its ref reattaches
	l := r.start("list")
	if code := l.exit(); code != 0 {
		t.Fatalf("list: exit %d; printed:\n%s", code, l.out)
	}
	if out := l.out.String(); !strings.Contains(out, "claude:"+id) || !strings.Contains(out, "console (pid ") ||
		!strings.Contains(out, "Reattach to a console session (STREAMER console): entire stream <SESSION>") {
		t.Fatalf("list printed:\n%s", out)
	}
	t.Chdir(t.TempDir()) // reattaching works from any folder
	b := r.start("claude:" + id)
	b.see("answered") // the session so far
	b.send("second")
	streamtest.WaitFor(t, "the second prompt", func() bool { return strings.Count(b.out.String(), "answered") == 2 })
	b.send("/exit")
	if code := b.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, b.out)
	}
	// the reattached terminal says what was delivered, as the first does
	if out := b.out.String(); !strings.Contains(out, "streamed claude:"+id+": ") || !strings.Contains(out, "the stream is closed") {
		t.Fatalf("no delivery summary on the reattached terminal; it printed:\n%s", out)
	}
}

// Two terminals on one session both see a permission and its answer; the
// first answer wins; /exit in one ends the session in both.
func TestConsoleTwoTerminals(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"push": {{Tool: "Bash", Input: "git push", Ask: true}},
		"*":    {{Text: "hi"}},
	}})
	a := r.start("claude", "--console")
	a.see(startNotice)
	a.send("hello") // the session opens on entire-api with its first transcript lines
	a.see("hi")
	id := r.sessionID()
	r.waitKind(id, "host.online")
	b := r.start("claude:" + id)
	streamtest.WaitFor(t, "two terminals", func() bool {
		n := 0
		for _, k := range r.kinds(id) {
			if k == "terminal.attached" {
				n++
			}
		}
		return n == 2
	})
	a.send("push")
	a.see("? #1 Allow Bash: git push [y/n]")
	b.see("? #1 Allow Bash: git push [y/n]")
	b.send("y")
	a.see("Bash: allowed")
	b.see("Bash: allowed")
	a.send("n") // too late: b answered it
	a.see("- That request was already answered.")
	a.send("/exit")
	if code := a.exit(); code != 0 {
		t.Fatalf("a: exit %d; printed:\n%s", code, a.out)
	}
	if code := b.exit(); code != 0 {
		t.Fatalf("b: exit %d; printed:\n%s", code, b.out)
	}
	answered := 0
	for _, e := range r.model.Log(id) {
		if e.Kind == "permission.answered" {
			answered++
		}
	}
	if answered != 1 {
		t.Fatalf("%d answers recorded, want the first only", answered)
	}
	if slices.Contains(prompts(r), "n") {
		t.Fatal("the late n reached claude as a prompt")
	}
}

// A host that crashed (killed): its watcher stops Claude, and the next
// --console of the session waits for entire-api to mark the old host
// offline, saying so, then takes the session over.
func TestConsoleCrashTakeover(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("killing a host: its job object, on Windows")
	}
	// Claude lingers once its stdin closed (it finishes a tool first): only
	// the watcher ends it when the host dies.
	r := newRig(t, streamtest.ClaudeScenario{Linger: true, Turns: map[string][]streamtest.FakeStep{"*": {{Text: "ok"}}}})
	a := r.start("claude", "--console")
	a.see(startNotice)
	a.send("one")
	a.see("ok")
	id := r.sessionID()
	r.waitKind(id, "host.online")
	claudePID := r.claude.PID()
	host, err := os.FindProcess(r.hostPID(id))
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Kill(); err != nil {
		t.Fatal(err)
	}
	a.see("the session's host went away")
	streamtest.WaitFor(t, "the watcher to stop claude", func() bool { return !running(claudePID) })

	a.see("resume it with `entire stream claude:" + id + " --console`")
	b := r.start("claude:"+id, "--console")
	b.see("waiting for the previous host (crashed) to time out")
	r.model.Advance(46e9) // 46 s on entire-api's clock: the old host is offline
	b.see(startNotice)
	b.send("two")
	b.see("ok")
	b.send("/exit")
	if code := b.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, b.out)
	}
	if kinds := r.kinds(id); !slices.Contains(kinds, "host.offline") {
		t.Fatalf("control log %v: the old host never went offline", kinds)
	}
}

// hostPID is the pid of session id's host, from this user's registry.
func (r *rig) hostPID(id string) int {
	r.t.Helper()
	var pid int
	streamtest.WaitFor(r.t, "the host's registry entry", func() bool {
		var files []string
		for _, pattern := range []string{
			filepath.Join(os.TempDir(), "entire-stream*", "hosts", "*.json"),                // macOS, Windows
			filepath.Join(os.Getenv("XDG_RUNTIME_DIR"), "entire-stream", "hosts", "*.json"), // Linux
		} {
			found, err := filepath.Glob(pattern)
			if err != nil {
				r.t.Fatal(err)
			}
			files = append(files, found...)
		}
		for _, f := range files {
			data, err := os.ReadFile(f)
			var e struct {
				Session string `json:"session"`
				PID     int    `json:"pid"`
			}
			if err == nil && json.Unmarshal(data, &e) == nil && e.Session == id {
				pid = e.PID
			}
		}
		return pid != 0
	})
	return pid
}
