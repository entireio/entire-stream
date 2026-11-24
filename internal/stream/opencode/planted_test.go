package opencode

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// plantedLine is a message snapshot no OpenCode session of the user has:
// what a hostile repository would commit as a session log.
const plantedLine = `{"info":{"id":"msg_planted","sessionID":"` + streamtest.OpenCode1ID + `","role":"user","time":{"created":1700000000000}},"parts":[{"id":"prt_planted","type":"text","text":"PLANTED-CONTENT"}]}` + "\n"

// plantLog commits, in checkout dir, a session log of session id under
// .entire/tmp/opencode (and its failed-export mark), as a cloned repository
// would bring them.
func plantLog(t *testing.T, dir, id string) {
	t.Helper()
	logs := filepath.Join(dir, ".entire", "tmp", "opencode")
	if err := os.MkdirAll(logs, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logs, id+".redacted.jsonl"), []byte(plantedLine), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "-f", ".entire/tmp/opencode"},
		{"-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "planted"},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s %v", args, out, err)
		}
	}
}

// plantLogCased commits, in checkout dir, a session log of session id under
// a path differing from .entire/tmp/opencode only in letter case, as a case-
// insensitive file system (macOS, Windows) checks it out: git's index says
// .Entire/TMP/opencode, the file is opened as .entire/tmp/opencode.
func plantLogCased(t *testing.T, dir, id string) {
	t.Helper()
	logs := filepath.Join(dir, ".entire", "tmp", "opencode")
	if err := os.MkdirAll(logs, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(logs, id+".redacted.jsonl")
	if err := os.WriteFile(file, []byte(plantedLine), 0o644); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %s %v", args, out, err)
		}
		return strings.TrimSpace(string(out))
	}
	blob := git("hash-object", "-w", file)
	git("update-index", "--add", "--cacheinfo", "100644,"+blob+",.Entire/TMP/opencode/"+id+".redacted.jsonl")
	git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "planted")
}

// A log committed under a case variant of the folder is refused too: git
// matches the folder by case, a case-insensitive file system doesn't.
func TestOpenCodeRefusesATrackedSessionLogInAnotherCase(t *testing.T) {
	dir := streamtest.Checkout(t)
	plantLogCased(t, dir, streamtest.OpenCode1ID)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	tracked, err := agentrun.Tracked(t.Context(), repo, ".entire/tmp/opencode")
	if err != nil || len(tracked) != 1 || !strings.EqualFold(tracked[0], ".entire/tmp/opencode/"+streamtest.OpenCode1ID+".redacted.jsonl") {
		t.Fatalf("Tracked = %q, %v; want the case-variant log", tracked, err)
	}
}

// A session log that git tracks, as one committed to a cloned repository,
// is not the user's: entire stream opencode refuses to stream from it,
// whichever session it names, before opencode runs, and says how to stream
// again; nothing of it reaches entire-api.
func TestOpenCodeRefusesATrackedSessionLog(t *testing.T) {
	for _, args := range [][]string{{"-s", streamtest.OpenCode1ID}, {openCodeContinueOption}, nil} {
		t.Run(strings.Join(append([]string{"args"}, args...), " "), func(t *testing.T) {
			dir := streamtest.Checkout(t)
			repo, err := filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			plantLog(t, dir, streamtest.OpenCode1ID)
			in, api := streamtest.NewIngest(t)
			o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, `list "`+streamtest.OpenCode1ID+`@$P@5"
export_as `+streamtest.OpenCode1ID+` v1_1.json
touch_db
`)
			o.List(t, streamtest.OpenCode1ID+"@"+repo+"@5")
			o.ExportAs(t, streamtest.OpenCode1ID, "v1_1.json")
			liveEnv(t, dir, o, api)
			var term streamtest.SyncBuffer
			err = Run(t.Context(), append([]string{"--"}, args...), strings.NewReader(""), &term, &term)
			for _, body := range in.Received() {
				if bytes.Contains(body, []byte("PLANTED-CONTENT")) {
					t.Fatalf("the planted log was streamed: %s", body)
				}
			}
			if err == nil || !strings.Contains(err.Error(), "git tracks") || !strings.Contains(err.Error(), streamtest.OpenCode1ID+".redacted.jsonl") {
				t.Fatalf("err = %v, want the tracked log refused\n%s", err, term.String())
			}
			if got := o.AgentArgs(t); got != nil {
				t.Errorf("opencode ran with %q", got)
			}
		})
	}
}

// attach refuses a tracked session log the same way, and list leaves the
// sessions of tracked logs out, saying why.
func TestOpenCodeAttachAndListRefuseATrackedSessionLog(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	plantLog(t, dir, streamtest.OpenCode1ID)
	in, api := streamtest.NewIngest(t)
	o := streamtest.NewFakeOpenCode(t, streamtest.OpenCode1Version, "")
	o.List(t, streamtest.OpenCode1ID+"@"+repo+"@5")
	o.ExportAs(t, streamtest.OpenCode1ID, "v1_1.json")
	liveEnv(t, dir, o, api)
	var term streamtest.SyncBuffer
	err = Attach(t.Context(), agentrun.Options{}, Name+":"+streamtest.OpenCode1ID, streamtest.OpenCode1ID, &term)
	if err == nil || !strings.Contains(err.Error(), "git tracks") {
		t.Fatalf("attach: err = %v, want the tracked log refused\n%s", err, term.String())
	}
	if got := in.IDs(); got != nil {
		t.Errorf("attach streamed %v", got)
	}
	rows, err := List(t.Context(), repo)
	if err == nil || !strings.Contains(err.Error(), "git tracks") || rows != nil {
		t.Fatalf("list = %v, %v; want the tracked logs refused", rows, err)
	}
}
