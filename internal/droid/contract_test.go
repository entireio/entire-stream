//go:build agentcontract

package droid

// Contract test against the real droid on PATH (mise run test:agents):
// where droid writes a new session's file, compared with the folder Expect
// watches and with where Locate, Latest and List look. It needs a real
// FACTORY_API_KEY and makes a model call per case: since 1.28 droid checks
// the key before writing the session (a dummy one fails "Authentication
// failed"), so without one the test skips. Each call uses Factory's
// cheapest model (droidModel), not droid's default. It runs droid exec, which the
// stream command refuses (it isn't interactive) but which writes its
// session where an interactive droid does.

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

// droidModel is the model each case asks: Factory's cheapest (Claude
// Haiku 5.5, a 0.04x multiplier in Factory's model list); droid's default
// is an Opus, and "reply with just OK" needs nothing more.
const droidModel = "claude-haiku-5-5"

func TestContractSessionPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "droid")
	key := os.Getenv("FACTORY_API_KEY")
	if key == "" {
		t.Skip("FACTORY_API_KEY is not set: droid 1.28 and later check the key before writing a session")
	}
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			if c.Long {
				t.Skip("droid doesn't shorten a long folder name: it can't write there (ENAMETOOLONG)")
			}
			if c.Name == "symlink" && runtime.GOOS == "windows" {
				// The fix for follow-up 68 removes this skip.
				t.Skip("follow-up 68: on Windows droid keeps the link in its header's cwd, which Locate, Latest and List don't follow")
			}
			home := agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, Home: home}
			env := agentcontract.Env("FACTORY_HOME_OVERRIDE="+home, "FACTORY_API_KEY="+key)

			predicted, err := Expect(cfg, c.Dir)
			if err != nil {
				t.Fatal(err)
			}
			sessions := filepath.Join(home, factoryFolder, sessionsFolder)
			before := agentcontract.Snapshot(t, sessions)
			agentcontract.Run(t, c, env, "droid", "exec", "-m", droidModel, "reply with just OK")
			got := agentcontract.Added(sessions, before, agentcontract.Snapshot(t, sessions), ".jsonl")
			if len(got) != 1 || filepath.Dir(got[0]) != predicted.store.dir {
				t.Fatalf("%s: predicted a new file in %s, droid wrote %v", version, predicted.store.dir, got)
			}
			file := got[0]

			ok, h, err := predicted.store.present(filepath.Base(file))
			if !ok || err != nil {
				t.Fatalf("%s: %s: no header read: %v", version, file, err)
			}
			if h.CWD != c.Dir || h.worker() {
				t.Errorf("%s: %s: header cwd %s (worker %v), want %s, not a worker's", version, file, h.CWD, h.worker(), c.Dir)
			}
			s, err := Locate(cfg, h.ID)
			switch {
			case err != nil:
				t.Errorf("%s: Locate(%s): %v", version, h.ID, err)
			case s.File != file:
				t.Errorf("%s: Locate(%s) = %s, want %s", version, h.ID, s.File, file)
			}
			latest, err := Latest(cfg, c.Dir)
			switch {
			case err != nil:
				t.Errorf("%s: Latest(%s): %v", version, c.Dir, err)
			case latest.ID != h.ID:
				t.Errorf("%s: Latest(%s) = %s, want %s", version, c.Dir, latest.ID, h.ID)
			}
			listed, err := List(cfg)
			if err != nil {
				t.Errorf("%s: List: %v", version, err)
			} else if !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == h.ID }) {
				t.Errorf("%s: List doesn't have %s: %v", version, h.ID, listed)
			}
		})
	}
}
