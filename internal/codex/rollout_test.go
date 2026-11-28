package codex

import (
	"context"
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
		{"archived", func(t *testing.T, cfg Config) string {
			dir := filepath.Join(cfg.CodexHome, "archived_sessions")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, rolloutName(rolloutID)), []byte(metaLine(cfg.Repo, "")), 0o600); err != nil {
				t.Fatal(err)
			}
			return rolloutID
		}, ErrArchived, []string{"unarchive"}},
		{"archived in a day folder", func(t *testing.T, cfg Config) string {
			dir := filepath.Join(cfg.CodexHome, "archived_sessions", "2030", "01", "02")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, rolloutName(rolloutID)+".zst"), []byte("zstd"), 0o600); err != nil {
				t.Fatal(err)
			}
			return rolloutID
		}, ErrArchived, nil},
		{"a continuation's window ID", func(t *testing.T, cfg Config) string {
			writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(cfg.Repo, ""))
			writeRollout(t, cfg, "2030/01/03", "rollout-2030-01-03T09-00-00-"+rolloutID+"_01a17007-0000-7000-8000-0000000000a2.jsonl", metaLine(cfg.Repo, ""))
			return "01a17007-0000-7000-8000-0000000000a2"
		}, ErrUnknownSession, []string{"resumed part of session " + rolloutID, "; use " + rolloutID}},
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

// A rollout whose session_meta names another session than its file name
// is refused.
func TestLocateRolloutRefusesAnotherSessionsMeta(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	other := strings.Replace(metaLine(cfg.Repo, ""), rolloutID, "01a17007-0000-7000-8000-0000000000b2", 1)
	writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), other)
	if _, err := LocateRollout(cfg, rolloutID); err == nil || !strings.Contains(err.Error(), "names session") {
		t.Fatalf("err = %v, want the mismatch refused", err)
	}
}

// A sessions folder that is a symbolic link (a dotfiles setup) is refused,
// saying so: links are never followed.
func TestLocateRolloutRefusesALinkedSessionsFolder(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	target := t.TempDir()
	if err := os.Symlink(target, filepath.Join(cfg.CodexHome, "sessions")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(target, "2030", "01", "02")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, rolloutName(rolloutID)), []byte(metaLine(cfg.Repo, "")), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LocateRollout(cfg, rolloutID); err == nil || !strings.Contains(err.Error(), "no symlinks") {
		t.Fatalf("err = %v, want the linked folder refused", err)
	}
}

// RootThread climbs a sub-agent's rollouts to the session that spawned
// them; a user's session, an unknown ID and a cycle stay as they are.
func TestRootThread(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	const (
		top   = "01a17007-0000-7000-8000-0000000000a1"
		child = "01a17007-0000-7000-8000-0000000000a2"
		grand = "01a17007-0000-7000-8000-0000000000a3"
		loopA = "01a17007-0000-7000-8000-0000000000a4"
		loopB = "01a17007-0000-7000-8000-0000000000a5"
	)
	meta := func(id, src string) string {
		return fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q,"cwd":%q,"source":%s}}`, id, cfg.Repo, src) + "\n"
	}
	spawned := func(parent string) string {
		return `{"subagent":{"thread_spawn":{"parent_thread_id":"` + parent + `","depth":1}}}`
	}
	writeRollout(t, cfg, "2030/01/02", rolloutName(top), meta(top, `"cli"`))
	writeRollout(t, cfg, "2030/01/02", rolloutName(child), meta(child, spawned(top)))
	writeRollout(t, cfg, "2030/01/03", rolloutName(grand), meta(grand, spawned(child)))
	writeRollout(t, cfg, "2030/01/03", rolloutName(loopA), meta(loopA, spawned(loopB)))
	writeRollout(t, cfg, "2030/01/03", rolloutName(loopB), meta(loopB, spawned(loopA)))
	for id, want := range map[string]string{
		top: top, child: top, grand: top,
		"01a17007-0000-7000-8000-0000000000ff": "01a17007-0000-7000-8000-0000000000ff",
		"not-an-id":                            "not-an-id",
	} {
		if got := RootThread(t.Context(), cfg.CodexHome, id, ""); got != want {
			t.Errorf("RootThread(%s) = %s, want %s", id, got, want)
		}
	}
	if got := RootThread(t.Context(), cfg.CodexHome, loopA, ""); got != loopA && got != loopB {
		t.Errorf("a cycle: %s", got)
	}
}

// HomeOfRollout reads Codex's home from a rollout's path (a hook's
// transcript_path); RootThread stops when its context ends.
func TestHomeOfRolloutAndRootThreadsBound(t *testing.T) {
	t.Parallel()
	base := t.TempDir() // absolute on every system (a drive on Windows)
	abs := func(p string) string { return filepath.Join(base, filepath.FromSlash(p)) }
	for p, want := range map[string]string{
		abs("h/.codex/sessions/2030/01/02/rollout-2030-01-02T03-04-05-x.jsonl"): abs("h/.codex"),
		abs("h/.codex/other/2030/01/02/rollout-x.jsonl"):                        "",
		abs("h/.codex/sessions/2030/01/02/notes.jsonl"):                         "",
		filepath.FromSlash("relative/sessions/2030/01/02/rollout-x.jsonl"):      "",
		"": "",
	} {
		if got, ok := HomeOfRollout(p); got != want || ok != (want != "") {
			t.Errorf("HomeOfRollout(%q) = %q %v, want %q", p, got, ok, want)
		}
	}
	cfg := rolloutConfig(t)
	const child, parent = "01a17007-0000-7000-8000-0000000000b1", "01a17007-0000-7000-8000-0000000000b0"
	writeRollout(t, cfg, "2030/01/02", rolloutName(child), fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q,"source":{"subagent":{"thread_spawn":{"parent_thread_id":%q}}}}}`+"\n", child, parent))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := RootThread(ctx, cfg.CodexHome, child, ""); got != child {
		t.Errorf("RootThread after its context ended = %s", got)
	}
	if got := RootThread(t.Context(), cfg.CodexHome, child, ""); got != parent {
		t.Errorf("RootThread = %s, want %s", got, parent)
	}
}
