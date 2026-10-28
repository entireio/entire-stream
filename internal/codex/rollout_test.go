package codex

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// rolloutID is a thread ID whose rollouts these tests write.
const rolloutID = "01a17007-0000-7000-8000-0000000000a1"

// metaLine is a session_meta line for rolloutID in cwd, with extra payload
// fields (JSON, after a comma) when given, else a plain "cli" source.
func metaLine(cwd, extra string) string {
	if extra != "" {
		extra = "," + extra
	} else {
		extra = `,"source":"cli"`
	}
	return fmt.Sprintf(`{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":%q,"cwd":%q,"originator":"codex_cli_rs"%s}}`, rolloutID, cwd, extra) + "\n"
}

// rolloutConfig is a Config whose Codex home and checkout are temp folders.
func rolloutConfig(t *testing.T) Config {
	t.Helper()
	return Config{Repo: t.TempDir(), CodexHome: t.TempDir()}
}

// writeRollout writes content as file name in day folder day (y/m/d) of
// cfg's Codex home and returns its path.
func writeRollout(t *testing.T, cfg Config, day, name, content string) string {
	t.Helper()
	dir := filepath.Join(cfg.CodexHome, "sessions", filepath.FromSlash(day))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func rolloutName(id string) string { return "rollout-2030-01-02T03-04-05-" + id + ".jsonl" }

func TestLocateRollout(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	cwd := filepath.Join(cfg.Repo, "sub")
	// Another session's file, and a day folder that isn't the ID's date:
	// day folders are local time, so the scan doesn't derive one.
	writeRollout(t, cfg, "2030/01/01", rolloutName("01a17007-0000-7000-8000-0000000000b2"), metaLine(cfg.Repo, ""))
	// A large session_meta (base instructions): read whole.
	big := fmt.Sprintf(`"source":"exec","base_instructions":{"text":%q}`, strings.Repeat("x", 40<<10))
	path := writeRollout(t, cfg, "2029/12/31", rolloutName(rolloutID), metaLine(cwd, big)+`{"type":"event_msg"}`+"\n")
	r, err := LocateRollout(cfg, rolloutID)
	if err != nil {
		t.Fatal(err)
	}
	if r != (Rollout{ID: rolloutID, Path: path, CWD: cwd}) {
		t.Fatalf("rollout = %+v", r)
	}
}

func TestLocateRolloutRefuses(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(t *testing.T, cfg Config) string // returns the ID to locate
		want  error
		says  []string
	}{
		{"invalid ID", func(*testing.T, Config) string { return "not-an-id" }, ErrInvalidID, nil},
		{"no Codex home", func(t *testing.T, cfg Config) string {
			if err := os.Remove(cfg.CodexHome); err != nil {
				t.Fatal(err)
			}
			return rolloutID
		}, ErrUnknownSession, []string{"not saved yet", "another CODEX_HOME"}},
		{"no such file", func(t *testing.T, cfg Config) string {
			writeRollout(t, cfg, "2030/01/02", rolloutName("01a17007-0000-7000-8000-0000000000b2"), metaLine(cfg.Repo, ""))
			return rolloutID
		}, ErrUnknownSession, []string{"not saved yet", "another CODEX_HOME"}},
		{"compressed", func(t *testing.T, cfg Config) string {
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID)+".zst", "zstd")
			return rolloutID
		}, ErrCompressed, []string{"Codex compressed this inactive session; resume it in Codex to follow it"}},
		{"outside the checkout", func(t *testing.T, cfg Config) string {
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(t.TempDir(), ""))
			return rolloutID
		}, ErrOutsideCheckout, nil},
		{"thread_source subagent", func(t *testing.T, cfg Config) string {
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, `"thread_source":"subagent"`))
			return rolloutID
		}, ErrSubagent, nil},
		{"subagent source", func(t *testing.T, cfg Config) string {
			// The real rollout shape: lower case.
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, `"source":{"subagent":{"thread_spawn":{"parent_thread_id":"01a17007-0000-7000-8000-0000000000b2","depth":1}}}`))
			return rolloutID
		}, ErrSubagent, nil},
		{"symlinked rollout", func(t *testing.T, cfg Config) string {
			target := filepath.Join(t.TempDir(), "elsewhere.jsonl")
			if err := os.WriteFile(target, []byte(metaLine(cfg.Repo, "")), 0o600); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(cfg.CodexHome, "sessions", "2030", "01", "02")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(dir, rolloutName(rolloutID))); err != nil {
				t.Fatal(err)
			}
			return rolloutID
		}, ErrUnknownSession, nil},
		{"no session_meta yet", func(t *testing.T, cfg Config) string {
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), "")
			return rolloutID
		}, ErrUnknownSession, nil},
		{"session_meta past 1 MiB", func(t *testing.T, cfg Config) string {
			huge := fmt.Sprintf(`"base_instructions":{"text":%q}`, strings.Repeat("x", 1<<20))
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, huge))
			return rolloutID
		}, errHeaderTooLarge, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cfg := rolloutConfig(t)
			id := c.setup(t, cfg)
			_, err := LocateRollout(cfg, id)
			if !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
			for _, s := range c.says {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("err = %q, want it to say %q", err, s)
				}
			}
		})
	}
}
