//go:build agentcontract

package pi

// Contract test against the real pi on PATH (mise run test:agents): where
// pi writes a session's file, compared with where Expect, Locate, Latest
// and List look. It needs no API key: with a dummy one pi writes the
// file, header and prompt included, before the request fails.

import (
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

func TestContractSessionPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "pi")
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			if c.Long {
				t.Skip("pi doesn't shorten a long folder name: it can't start there (ENAMETOOLONG)")
			}
			if c.Name == "symlink" && runtime.GOOS == "windows" {
				// The fix for follow-up 68 removes this skip.
				t.Skip("follow-up 68: on Windows pi keeps the link in its cwd (header, and folder name without --session), which Locate, Latest and List don't follow")
			}
			home := agentcontract.Home(t)
			cfg := Config{Repo: c.Repo, PiHome: home}
			env := agentcontract.Env("PI_CODING_AGENT_DIR="+home, "ANTHROPIC_API_KEY=sk-ant-invalid")

			// The stream command's new session: --session <file it names>.
			predicted, err := Expect(cfg, c.Dir, "")
			if err != nil {
				t.Fatal(err)
			}
			got := runPi(t, c, home, env, "--session", predicted.File)
			if len(got) != 1 || got[0] != predicted.File {
				t.Fatalf("%s: predicted %s, pi wrote %v", version, predicted.File, got)
			}
			checkFound(t, version, cfg, c, predicted.store, got[0])

			// A session pi names itself, which --continue picks: in the
			// same folder.
			got = runPi(t, c, home, env)
			if len(got) != 1 || filepath.Dir(got[0]) != filepath.Dir(predicted.File) {
				t.Fatalf("%s: pi without --session wrote %v, want one file in %s", version, got, filepath.Dir(predicted.File))
			}
			checkFound(t, version, cfg, c, predicted.store, got[0])
		})
	}
}

// runPi runs pi -p once in c with args, and returns the session files it
// added to Pi's home.
func runPi(t *testing.T, c agentcontract.Checkout, home string, env []string, args ...string) []string {
	t.Helper()
	sessions := filepath.Join(home, sessionsFolder)
	before := agentcontract.Snapshot(t, sessions)
	args = append(append([]string{"-p", "--provider", "anthropic", "--model", "haiku"}, args...), "reply with just OK")
	agentcontract.Run(t, c, env, "pi", args...)
	return agentcontract.Added(sessions, before, agentcontract.Snapshot(t, sessions), ".jsonl")
}

// checkFound checks that file, in st, has a header Pi's home reads, naming
// c.Dir, and that Locate, Latest and List find it.
func checkFound(t *testing.T, version string, cfg Config, c agentcontract.Checkout, st *store, file string) {
	t.Helper()
	ok, h, err := st.present(filepath.Base(file))
	if !ok || err != nil {
		t.Fatalf("%s: %s: no header read: %v", version, file, err)
	}
	if h.CWD != c.Dir {
		t.Errorf("%s: %s: header cwd %s, want %s", version, file, h.CWD, c.Dir)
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
	case latest.File != file || latest.ID != h.ID:
		t.Errorf("%s: Latest(%s) = %s (%s), want %s (%s)", version, c.Dir, latest.File, latest.ID, file, h.ID)
	}
	listed, err := List(cfg)
	if err != nil {
		t.Errorf("%s: List: %v", version, err)
	} else if !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == h.ID }) {
		t.Errorf("%s: List doesn't have %s: %v", version, h.ID, listed)
	}
}
