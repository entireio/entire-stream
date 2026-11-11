//go:build agentcontract && unix

package cursor

// Contract test against the real cursor-agent on PATH (mise run
// test:agents): where an interactive cursor-agent launched with
// --new-session-id writes the session's transcript and its chat
// (meta.json), compared with Expect's prediction and with where Locate,
// Latest and List look. It needs a Cursor login (CURSOR_API_KEY, or one
// made with cursor-agent login) and a model call per case: cursor-agent
// checks the login before writing anything. It runs cursor-agent in a
// terminal: with --print it ignores --new-session-id.

import (
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

func TestContractTranscriptPlace(t *testing.T) {
	version := agentcontract.Require(t, "cursor-agent")
	// cursor-agent status reports only a saved login (cursor-agent login),
	// not CURSOR_API_KEY, which the agent itself uses. It is asked with the
	// cases' empty folders: a login saved in the config folder (Linux) is
	// not there for the agent, one in the keychain (macOS) is.
	if os.Getenv("CURSOR_API_KEY") == "" {
		status := exec.CommandContext(t.Context(), "cursor-agent", "status")
		status.Env = agentcontract.Env("CURSOR_DATA_DIR="+agentcontract.Home(t), "CURSOR_CONFIG_DIR="+agentcontract.Home(t))
		if out, err := status.CombinedOutput(); err != nil || !strings.Contains(string(out), "Logged in") {
			t.Skipf("cursor-agent is not logged in where the test runs it (set CURSOR_API_KEY): %v %s", err, out)
		}
	}
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			if c.Long {
				t.Skip("cursor-agent doesn't shorten a long folder name: it writes no session there")
			}
			if c.Name == "subfolder" {
				// The fix for follow-up 64 removes this skip.
				t.Skip("follow-up 64: cursor-agent writes the transcript under the git root's projects folder, not the subfolder's Expect predicts")
			}
			// Not in parallel: cursor-agents started together stall.
			data, config := agentcontract.Home(t), agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, DataDir: data, ConfigDir: config}
			env := agentcontract.Env("CURSOR_DATA_DIR="+data, "CURSOR_CONFIG_DIR="+config)

			id := agentcontract.NewUUID(t)
			predicted, err := Expect(cfg, c.Dir, id)
			if err != nil {
				t.Fatal(err)
			}
			projects := filepath.Join(data, projectsFolder)
			before := agentcontract.Snapshot(t, projects)
			added := func() []string {
				return agentcontract.Added(projects, before, agentcontract.Snapshot(t, projects), ".jsonl")
			}
			agentcontract.RunTTY(t, c, env, func() bool {
				got := added()
				return len(got) > 0 && agentcontract.Exists(got[0])
			}, "cursor-agent", "--trust", "--model", "auto", "--new-session-id", id, "reply with just OK")
			if got := added(); len(got) != 1 || got[0] != predicted.File {
				t.Fatalf("%s: predicted %s, cursor-agent wrote %v", version, predicted.File, got)
			}

			meta := filepath.Join(config, chatsFolder, bucketName(physical(c.Dir)), id, metaFile)
			if !agentcontract.Exists(meta) {
				t.Errorf("%s: no chat at %s; chats: %v", version, meta, slices.Sorted(maps.Keys(agentcontract.Snapshot(t, filepath.Join(config, chatsFolder)))))
			}
			s, err := Locate(cfg, id)
			switch {
			case err != nil:
				t.Errorf("%s: Locate(%s): %v", version, id, err)
			case s.File != predicted.File || s.Dir != c.Dir:
				t.Errorf("%s: Locate(%s) = %s in %s, want %s in %s", version, id, s.File, s.Dir, predicted.File, c.Dir)
			}
			latest, err := Latest(cfg, c.Dir)
			switch {
			case err != nil:
				t.Errorf("%s: Latest(%s): %v", version, c.Dir, err)
			case latest.ID != id:
				t.Errorf("%s: Latest(%s) = %s, want %s", version, c.Dir, latest.ID, id)
			}
			listed, err := List(cfg)
			if err != nil {
				t.Errorf("%s: List: %v", version, err)
			} else if !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == id }) {
				t.Errorf("%s: List doesn't have %s: %v", version, id, listed)
			}
		})
	}
}
