//nolint:goconst // the tests' literal inputs and outputs, as written
package claude

import (
	"slices"
	"testing"
)

func TestHeadlessArgs(t *testing.T) {
	t.Parallel()
	const id = "6f1c2a8e-4b3d-4e5f-9a7b-1c2d3e4f5a6b"
	driver := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-prompt-tool", "stdio"}
	for _, tc := range []struct {
		name   string
		resume bool
		user   []string
		want   []string
	}{
		{"a new session", false, nil, append(slices.Clone(driver), "--session-id", id)},
		{"a resumed session", true, nil, append(slices.Clone(driver), "--resume", id)},
		{"the user's arguments last, as given", false, []string{"--model", "haiku", "--permission-mode", "auto"},
			append(slices.Clone(driver), "--session-id", id, "--model", "haiku", "--permission-mode", "auto")},
		{"bypass passed on: Claude decides", true, []string{"--dangerously-skip-permissions"},
			append(slices.Clone(driver), "--resume", id, "--dangerously-skip-permissions")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			user := slices.Clone(tc.user)
			got := HeadlessArgs(id, tc.resume, user)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("HeadlessArgs = %q\nwant %q", got, tc.want)
			}
			if !slices.Equal(user, tc.user) {
				t.Fatalf("the user's arguments changed: %q", user)
			}
		})
	}
}

func TestVersionAtLeast(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		v, minimum string
		want       bool
	}{
		{"2.1.0", "2.1.0", true},
		{"2.1.10", "2.1.9", true},
		{"2.2", "2.1.0", true},
		{"2.1", "2.1.0", false}, // fewer parts: not known to be at least
		{"2.0.99", "2.1.0", false},
		{"3.0.0", "2.1.0", true},
		{"", "2.1.0", false},
		{"2.x.0", "2.1.0", false},
	} {
		if got := VersionAtLeast(tc.v, tc.minimum); got != tc.want {
			t.Errorf("VersionAtLeast(%q, %q) = %v, want %v", tc.v, tc.minimum, got, tc.want)
		}
	}
	if got := parseVersion("2.1.3 (Claude Code)\n"); got != "2.1.3" {
		t.Errorf("parseVersion = %q", got)
	}
}
