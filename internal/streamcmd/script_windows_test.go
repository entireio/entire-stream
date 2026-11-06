package streamcmd

import "testing"

// script skips the test: fake agents and entire are shell scripts.
func script(t *testing.T, _, _ string) string {
	t.Helper()
	t.Skip("fake agents and entire are shell scripts")
	return ""
}
