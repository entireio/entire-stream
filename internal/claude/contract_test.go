//go:build agentcontract

package claude

// Contract test against the real claude on PATH (mise run test:agents):
// where claude writes a session's transcript, compared with where Expect,
// Locate, Latest and List look. It needs no API key: claude writes the
// transcript, prompt included, before the request fails for want of a
// login.

import (
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

const contractPrompt = "reply with just OK"

func TestContractTranscriptPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "claude")
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			if c.Long && runtime.GOOS == "windows" {
				t.Skip("Windows starts no process in a folder over MAX_PATH (260 characters): \"The directory name is invalid\"")
			}
			home := agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, ClaudeHome: home}
			// No login: claude writes the transcript, then fails "Not logged in".
			env := agentcontract.Env("CLAUDE_CONFIG_DIR="+home,
				"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX")

			// The stream command's new session: --session-id <id>.
			id := agentcontract.NewUUID(t)
			predicted, err := Expect(cfg, c.Dir, id)
			if err != nil {
				t.Fatal(err)
			}
			got := runClaude(t, c, home, env, "--session-id", id)
			if len(got) != 1 {
				t.Fatalf("%s: predicted %s, claude wrote %v", version, predicted.Transcript, got)
			}
			first := got[0]
			checkPlace(t, version, cfg, c, predicted, first)
			checkFound(t, version, cfg, c, id, first)

			// A session claude names itself, which --continue picks: in the
			// store the first run wrote to (for a long name, the one with the
			// hash claude chose).
			got = runClaude(t, c, home, env)
			if len(got) != 1 {
				t.Fatalf("%s: claude without --session-id wrote %v, want one transcript", version, got)
			}
			own := strings.TrimSuffix(filepath.Base(got[0]), ".jsonl")
			if filepath.Dir(got[0]) != filepath.Dir(first) {
				t.Errorf("%s: claude named its session %s, in another store than %s", version, got[0], filepath.Dir(first))
			}
			checkFound(t, version, cfg, c, own, got[0])
		})
	}
}

// runClaude runs claude -p once in c with args, and returns the transcripts
// it added to the Claude home.
func runClaude(t *testing.T, c agentcontract.Checkout, home string, env []string, args ...string) []string {
	t.Helper()
	projects := projectsDir(home)
	before := agentcontract.Snapshot(t, projects)
	args = append(append([]string{"-p", "--model", "haiku"}, args...), contractPrompt)
	agentcontract.Run(t, c, env, "claude", args...)
	// Only the stores' own transcripts: not a subagent's (<id>/subagents/).
	return slices.DeleteFunc(agentcontract.Added(projects, before, agentcontract.Snapshot(t, projects), ".jsonl"),
		func(f string) bool { return filepath.Dir(filepath.Dir(f)) != projects })
}

// checkPlace compares the transcript claude wrote with Expect's prediction
// before launch: the same path or, for a long store name, a store with its
// prefix, which Expect resolves once the transcript is there.
func checkPlace(t *testing.T, version string, cfg Config, c agentcontract.Checkout, predicted Session, got string) {
	t.Helper()
	if predicted.store.prefix == "" {
		if got != predicted.Transcript {
			t.Errorf("%s: predicted %s, claude wrote %s", version, predicted.Transcript, got)
		}
		return
	}
	if store := filepath.Base(filepath.Dir(got)); !strings.HasPrefix(store, predicted.store.prefix) {
		t.Errorf("%s: predicted a store named %s*, claude wrote %s", version, predicted.store.prefix, got)
	}
	again, err := Expect(cfg, c.Dir, predicted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.Transcript != got {
		t.Errorf("%s: Expect resolves the long store to %s, claude wrote %s", version, again.Transcript, got)
	}
}

// checkFound checks that Locate, Latest and List find session id, whose
// transcript is file, as having run in c.Dir.
func checkFound(t *testing.T, version string, cfg Config, c agentcontract.Checkout, id, file string) {
	t.Helper()
	s, err := Locate(cfg, id)
	switch {
	case err != nil:
		t.Errorf("%s: Locate(%s): %v", version, id, err)
	case s.Transcript != file || s.Dir != c.Dir:
		t.Errorf("%s: Locate(%s) = %s in %s, want %s in %s", version, id, s.Transcript, s.Dir, file, c.Dir)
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
}
