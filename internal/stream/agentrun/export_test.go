package agentrun

import (
	"testing"
	"time"
)

// SetGitStatusWait bounds list --live's git status to d for the test.
// Tests using it don't run in parallel.
func SetGitStatusWait(t *testing.T, d time.Duration) {
	t.Helper()
	before := gitStatusWait
	gitStatusWait = d
	t.Cleanup(func() { gitStatusWait = before })
}
