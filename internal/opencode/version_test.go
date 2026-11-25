package opencode

import (
	"bytes"
	"os"
	"testing"
)

// The version is read as the CLI reads it: the first field that is a
// version; only 0.x and 1.x select OpenCode 1's commands.
func TestReadVersion(t *testing.T) {
	t.Parallel()
	for out, want := range map[string]string{
		"1.18.33\n":           "v1.18.33",
		"opencode v2.2.6\n":   "v2.2.6",
		"0.15.31":             "v0.15.31",
		"2.3.0-beta.1":        "v2.3.0-beta.1",
		"dev\n":               "",
		"1.2\n":               "",
		"1.2.3+build.5\n":     "",
		"opencode 01.2.3\n":   "",
		"\x1b[1m2.0.0\x1b[0m": "",
	} {
		if got := readVersion(out); got != want {
			t.Errorf("readVersion(%q) = %q, want %q", out, got, want)
		}
	}
}

// DetectVersion reads `opencode --version`: 1.x selects OpenCode 1's
// commands, 2.x OpenCode 2's.
func TestDetectVersion(t *testing.T) {
	t.Parallel()
	for _, version := range openCodeVersions {
		o := newFakeOpenCode(t, version)
		warmUp(t, o.cfg)
		if got, want := DetectVersion(t.Context(), o.cfg.Bin), o.cfg.Version; got != want {
			t.Errorf("DetectVersion = %+v, want %+v", got, want)
		}
	}
}

// warmUp runs the fake opencode once, without DetectVersion's 5 s bound:
// macOS checks a new executable on its first run, which can take seconds
// on a busy machine.
func warmUp(t *testing.T, cfg Config) {
	t.Helper()
	if _, err := run(t.Context(), cfg, cfg.Repo, 1<<10, []string{"--version"}); err != nil {
		t.Fatal(err)
	}
}

// An opencode whose version can't be read is taken for OpenCode 2, and a
// command that then fails is run again as OpenCode 1's.
func TestUnreadableVersionTriesBoth(t *testing.T) {
	t.Parallel()
	o := newFakeOpenCode(t, "1.18.33")
	script, err := os.ReadFile(o.cfg.Bin)
	if err != nil {
		t.Fatal(err)
	}
	script = bytes.Replace(script, []byte(`*:--version) echo "$V";;`), []byte(`*:--version) echo dev;;`), 1)
	if err := os.WriteFile(o.cfg.Bin, script, 0o700); err != nil {
		t.Fatal(err)
	}
	settleExecutable(t, o.cfg.Bin)
	warmUp(t, o.cfg)
	o.cfg.Version = DetectVersion(t.Context(), o.cfg.Bin)
	if !o.cfg.Version.Guessed || o.cfg.Version.V1 {
		t.Fatalf("version %+v, want guessed OpenCode 2", o.cfg.Version)
	}
	o.sessions(t, testID, o.cfg.Repo)
	o.exports(t, "v1_1.json")
	if _, err := Locate(t.Context(), o.cfg, testID); err != nil {
		t.Fatal(err)
	}
	if got, err := export(t.Context(), o.cfg, testID); err != nil || !bytes.Equal(got, fixture(t, "v1_1.json")) {
		t.Fatalf("export: %v", err)
	}
}
