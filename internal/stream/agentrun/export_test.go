package agentrun

import (
	"testing"
	"time"
)

// The heads-up's test seams, for the command tests of package agentrun_test
// (which run entire stream claude and attach, importing their packages).
var (
	SetHeadsUpEvery     = setHeadsUpEvery
	RecordNotifications = recordNotifications
)

// SetGitStatusWait bounds list --live's git status to d for the test.
// Tests using it don't run in parallel.
func SetGitStatusWait(t *testing.T, d time.Duration) {
	t.Helper()
	before := gitStatusWait
	gitStatusWait = d
	t.Cleanup(func() { gitStatusWait = before })
}
