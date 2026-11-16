//go:build agentcontract

package codex

// Contract test against the real codex on PATH (mise run test:agents):
// where codex saves a session's rollout, and what its session_meta says,
// compared with where LocateRollout and List look. It needs no login: with
// none codex saves the rollout, prompt included, before the request fails.
// It runs codex exec, which the stream command refuses (it isn't
// interactive) but which saves its rollout where an interactive codex
// does; what the terminal TUI's session_meta says (its originator and
// source, which Expect checks) isn't covered.

import (
	"path/filepath"
	"regexp"
	"slices"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

// rolloutPlace is a rollout's path below Codex's home: a day folder, and a
// name with its start time and session ID.
var rolloutPlace = regexp.MustCompile(`^sessions/\d{4}/\d{2}/\d{2}/rollout-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-([0-9a-f-]{36})\.jsonl$`)

func TestContractSessionPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "codex")
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			home := agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, CodexHome: home}
			// No login: Codex's own (in its home) is the test's empty one,
			// and the API key variables are removed.
			env := agentcontract.Env("CODEX_HOME="+home, "OPENAI_API_KEY", "CODEX_API_KEY")

			// Only its sessions: Codex unpacks its plugins in its home too.
			sessions := filepath.Join(home, "sessions")
			before := agentcontract.Snapshot(t, sessions)
			agentcontract.Run(t, c, env, "codex", "exec", "reply with just OK")
			got := agentcontract.Added(sessions, before, agentcontract.Snapshot(t, sessions), ".jsonl")
			if len(got) != 1 {
				t.Fatalf("%s: codex saved %v, want one rollout", version, got)
			}
			rel, err := filepath.Rel(home, got[0])
			if err != nil {
				t.Fatal(err)
			}
			m := rolloutPlace.FindStringSubmatch(filepath.ToSlash(rel))
			if m == nil || !ValidID(m[1]) {
				t.Fatalf("%s: rollout at %s, want sessions/YYYY/MM/DD/rollout-<time>-<id>.jsonl", version, rel)
			}
			id := m[1]

			r, err := LocateRollout(cfg, id)
			switch {
			case err != nil:
				t.Fatalf("%s: LocateRollout(%s): %v", version, id, err)
			case r.Path != got[0]:
				t.Errorf("%s: LocateRollout(%s) = %s, want %s", version, id, r.Path, got[0])
			case r.CWD != c.Dir:
				t.Errorf("%s: %s: session_meta cwd %s, want %s", version, rel, r.CWD, c.Dir)
			}
			listed, err := List(t.Context(), cfg)
			if err != nil {
				t.Fatalf("%s: List: %v", version, err)
			}
			if !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == id && l.Dir == c.Dir }) {
				t.Errorf("%s: List doesn't have %s in %s: %v", version, id, c.Dir, listed)
			}
		})
	}
}
