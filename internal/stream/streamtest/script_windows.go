package streamtest

import "testing"

// skipShellScripts skips the test: the fake agents and entire are shell
// scripts (follow-up 14).
func skipShellScripts(t *testing.T) {
	t.Helper()
	t.Skip("fake agents and entire are shell scripts")
}
