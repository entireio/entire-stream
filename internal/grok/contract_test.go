//go:build agentcontract && unix

package grok

// Contract test against the real grok on PATH (mise run test:agents): where a
// grok launched with --session-id writes the session, compared with Expect's
// prediction and with where Locate, Latest and List look. It needs
// XAI_API_KEY and a model call per case.

import (
	"os"
	"slices"
	"testing"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

func TestContractSessionPlace(t *testing.T) {
	t.Parallel()
	version := agentcontract.Require(t, "grok")
	if os.Getenv("XAI_API_KEY") == "" {
		t.Skip("set XAI_API_KEY: grok checks the login before writing anything")
	}
	launch, err := Version(t.Context(), "grok")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range agentcontract.Checkouts(t) {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			if c.Long {
				t.Skip("Expect refuses a folder whose name Grok shortens")
			}
			cfg := Config{Repo: c.Repo, Home: agentcontract.Home(t), Launch: launch}
			id := agentcontract.NewUUID(t)
			predicted, err := Expect(cfg, c.Dir, id)
			if err != nil {
				t.Fatal(err)
			}
			before := agentcontract.Snapshot(t, cfg.Home)
			agentcontract.Run(t, c, agentcontract.Env("GROK_HOME="+cfg.Home), "grok", "--trust", "--session-id", id, "-p", "reply with just OK")
			added := agentcontract.Added(cfg.Home, before, agentcontract.Snapshot(t, cfg.Home), predicted.name)
			if len(added) != 1 || added[0] != predicted.File {
				t.Fatalf("%s: predicted %s, grok wrote %v", version, predicted.File, added)
			}
			if s, err := Locate(cfg, id); err != nil || s.File != predicted.File || s.CWD != c.Dir {
				t.Errorf("%s: Locate = %s in %s (err %v), want %s in %s", version, s.File, s.CWD, err, predicted.File, c.Dir)
			}
			if s, err := Latest(cfg, c.Dir); err != nil || s.ID != id {
				t.Errorf("%s: Latest = %s (err %v), want %s", version, s.ID, err, id)
			}
			if listed, err := List(cfg); err != nil || !slices.ContainsFunc(listed, func(l Listed) bool { return l.ID == id }) {
				t.Errorf("%s: List = %v (err %v), want %s in it", version, listed, err, id)
			}
		})
	}
}
