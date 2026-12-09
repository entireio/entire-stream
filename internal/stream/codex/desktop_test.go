//go:build darwin

package codex

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func TestDesktopBinaryFollowsOnlyApprovedThread(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "entire-stream")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../../cmd/entire-stream").CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	for _, action := range []string{"archive", "quit"} {
		t.Run(action, func(t *testing.T) { testDesktopThread(t, bin, action) })
	}
}

func testDesktopThread(t *testing.T, bin, action string) {
	t.Helper()
	const origin = `"source":"vscode","originator":"Codex Desktop"`
	repo, in := ownCodexEnvOf(t, origin)
	home := os.Getenv(codexHomeEnv)
	const other = "01a239cd-3d85-76c0-846c-dfa6f7fa7fc2"
	writeRollout(t, home, other, metaPayload(other, repo, origin)+strings.ReplaceAll(rolloutTurn, "Hello.", "PRIVATE OTHER THREAD"))
	dir := filepath.Join(home, "thread-writer-locks")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// One app-server holds both writer files in the same checkout.
	exe := filepath.Join(t.TempDir(), "codex")
	if out, err := exec.CommandContext(t.Context(), "cp", os.Args[0], exe).CombinedOutput(); err != nil {
		t.Fatalf("copy: %v %s", err, out)
	}
	server := exec.CommandContext(t.Context(), exe, "-c", "features.code_mode_host=true", "app-server")
	server.Env = append(os.Environ(), sleepEnv+"=1")
	for _, id := range []string{ownCodexID, other} {
		f, err := os.Create(filepath.Join(dir, id+".lock"))
		if err != nil {
			t.Fatal(err)
		}
		server.ExtraFiles = append(server.ExtraFiles, f)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = server.Process.Kill() //nolint:errcheck // helper may already have exited
		_ = server.Wait()         //nolint:errcheck // expected after killing the helper
	})
	for _, f := range server.ExtraFiles {
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	in.SetApproval("pending")
	ask := func(id string) {
		t.Helper()
		t.Setenv(codexThreadEnv, id)
		out, err := exec.CommandContext(t.Context(), bin, "codex").CombinedOutput()
		if err != nil || !bytes.Contains(out, []byte("/stream-approvals/")) {
			t.Fatalf("request %s: %v %s", id, err, out)
		}
	}
	ask(other)
	ask(ownCodexID)
	if ids := in.IDs(); len(ids) != 0 {
		t.Fatalf("pending uploads %v", ids)
	}
	in.SetSessionApproval(other, "declined")
	in.SetSessionApproval(ownCodexID, "approved")
	records := func() string {
		var b strings.Builder
		for _, ev := range in.Events(ownCodexID) {
			b.Write(ev)
		}
		return b.String()
	}
	streamtest.WaitFor(t, "approved history", func() bool { return strings.Contains(records(), "Hello.") })
	if err := os.Remove(filepath.Join(dir, other+".lock")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond) // at least one lifecycle poll with only the other thread closed
	name := "rollout-2030-01-02T03-04-05-" + ownCodexID + ".jsonl"
	source := filepath.Join(home, "sessions", "2030", "01", "02", name)
	turn := func(tag string) string {
		return strings.NewReplacer("t1", "turn-"+tag, "u1", "user-"+tag, "m1", "message-"+tag, "Hello.", tag).Replace(rolloutTurn)
	}
	streamtest.AppendTo(t, source, turn("AFTER-IDLE"))
	streamtest.WaitFor(t, "live turn", func() bool { return strings.Contains(records(), "AFTER-IDLE") })
	streamtest.AppendTo(t, source, turn("FINAL-MESSAGE"))
	if action == "quit" {
		if err := server.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = server.Wait() //nolint:errcheck // killed app-server, also reap it before checking the close
	} else {
		archive := filepath.Join(home, "archived_sessions")
		if err := os.Mkdir(archive, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(source, filepath.Join(archive, name)); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, ownCodexID+".lock")); err != nil {
			t.Fatal(err)
		}
	}
	streamtest.WaitFor(t, action+" close", func() bool {
		got := in.Stored(ownCodexID)
		return len(got) > 0 && got[len(got)-1] == streamtest.KindClose
	})
	if ids := in.IDs(); len(ids) != 1 || ids[0] != ownCodexID || !strings.Contains(records(), "FINAL-MESSAGE") || strings.Contains(records(), "PRIVATE OTHER THREAD") {
		t.Fatalf("archive or isolation failed: sessions %v, events %s", ids, records())
	}
}

func TestDesktopFollowRechecksOnlyInconclusiveOwnership(t *testing.T) {
	changed := errors.New("writer changed")
	for _, tc := range []struct {
		name    string
		results []error
		want    bool
	}{
		{"confirmed", []error{nil}, true},
		{"temporary probe failure", []error{errWriterProbe, nil}, true},
		{"repeated failure", []error{errWriterProbe, errWriterProbe}, false},
		{"changed after failure", []error{errWriterProbe, changed}, false},
		{"ownership changed", []error{changed}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			got := desktopStillOwned(t.Context(), func() error {
				err := tc.results[calls]
				calls++
				return err
			})
			if got != tc.want || calls != len(tc.results) {
				t.Fatalf("still owned = %v after %d probes", got, calls)
			}
		})
	}
}
