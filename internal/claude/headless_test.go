package claude

import (
	"slices"
	"testing"
)

func TestHeadlessArgs(t *testing.T) {
	t.Parallel()
	const id = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	base := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
		"--permission-prompt-tool", "stdio", "--replay-user-messages"}
	got := HeadlessArgs(id, false, []string{"--model", "haiku", "--permission-mode", "acceptEdits"})
	want := append(slices.Clone(base), "--session-id", id, "--model", "haiku", "--permission-mode", "acceptEdits")
	if !slices.Equal(got, want) {
		t.Errorf("new: %q\nwant %q", got, want)
	}
	got = HeadlessArgs(id, true, nil)
	want = append(slices.Clone(base), "--resume", id)
	if !slices.Equal(got, want) {
		t.Errorf("resume: %q\nwant %q", got, want)
	}
}

func TestVersionAtLeast(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		v    string
		want bool
	}{
		{"2.1.333", true}, {"2.1.334", true}, {"2.2.0", true}, {"10.0.0", true},
		{"2.1.332", false}, {"2.0.999", false}, {"1.9.9", false}, {"", false}, {"dev", false},
	} {
		if got := VersionAtLeast(tt.v, MinConsoleVersion); got != tt.want {
			t.Errorf("VersionAtLeast(%q) = %v, want %v", tt.v, got, tt.want)
		}
	}
}

func TestParseVersion(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"2.1.333 (Claude Code)\n": "2.1.333", "2.1.40\n": "2.1.40", "": ""} {
		if got := parseVersion(in); got != want {
			t.Errorf("parseVersion(%q) = %q, want %q", in, got, want)
		}
	}
}
