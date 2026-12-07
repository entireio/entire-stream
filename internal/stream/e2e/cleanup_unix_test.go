//go:build unix

package e2e

import (
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A test that ends with its command still running leaves no host and no
// fake claude behind: the rig's cleanup ends the command, and the per-user
// folder's cleanup its host (its watcher then stops the fake claude).
func TestRigCleanupLeavesNoProcess(t *testing.T) {
	var pid int
	t.Run("a test that never ends its command", func(t *testing.T) {
		r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{"*": {{Text: "hi"}}}})
		x := r.start("claude", "--console")
		x.see(startNotice)
		x.send("hello")
		x.see("hi")
		streamtest.WaitFor(t, "the fake claude's pid", func() bool { pid = r.claude.PID(); return pid != 0 })
	})
	streamtest.WaitFor(t, "the fake claude to be gone", func() bool { return !running(pid) })
}
