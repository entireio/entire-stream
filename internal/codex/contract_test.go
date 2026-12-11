//go:build agentcontract

package codex

// Contract test against the real codex on PATH (mise run test:agents):
// where codex saves a session's rollout, and what its session_meta says,
// compared with where LocateRollout and List look. It needs no login:
// codex runs with a made-up API key against a local provider that refuses
// every request (codex 0.176 stops before saving anything without a
// login), and saves the rollout, prompt included, before the request fails.
// It runs codex exec, which the stream command refuses (it isn't
// interactive) but which saves its rollout where an interactive codex
// does; what the terminal TUI's session_meta says (its originator and
// source, which Expect checks) isn't covered.

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

// rolloutPlace is a rollout's path below Codex's home: a day folder, and a
// name with its start time and session ID.
var rolloutPlace = regexp.MustCompile(`^sessions/\d{4}/\d{2}/\d{2}/rollout-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-([0-9a-f-]{36})\.jsonl$`)

func TestContractSessionPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "codex")
	var asked atomic.Int64
	refuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		http.Error(w, `{"error":{"message":"contract test"}}`, http.StatusUnauthorized)
	}))
	t.Cleanup(refuse.Close)
	// After the subtests: codex asked the refusing provider, no other one.
	t.Cleanup(func() {
		if asked.Load() == 0 && !t.Failed() {
			t.Errorf("%s: codex never asked the test's provider", version)
		}
	})
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			home := agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, CodexHome: home}
			// No real login: Codex's home is the test's, its provider the
			// refusing server, its key made up, and OpenAI's key removed.
			config := "model_provider = \"contract\"\n\n[model_providers.contract]\n" +
				"name = \"contract\"\nbase_url = \"" + refuse.URL + "/v1\"\n" +
				"env_key = \"CODEX_API_KEY\"\nwire_api = \"responses\"\n"
			if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0o600); err != nil {
				t.Fatal(err)
			}
			env := agentcontract.Env("CODEX_HOME="+home, "OPENAI_API_KEY", "CODEX_API_KEY=contract-test-not-a-key")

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
