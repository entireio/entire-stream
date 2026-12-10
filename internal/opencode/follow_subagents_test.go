package opencode

import (
	"testing"
	"time"
)

// The activity rule: when a subagent is exported (due, on a look; changed:
// the database changed), when a poll asks for its export (wake), and what
// an export notes (exported).
func TestSubagentActivity(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	// child is a subagent final-exported long ago, changed by mod.
	child := func(mod func(*tracked)) *tracked {
		c := &tracked{parent: testID, changedAt: ago(time.Hour), slowAt: ago(time.Hour), final: true}
		if mod != nil {
			mod(c)
		}
		return c
	}
	window := func(c *tracked) { c.activeUntil, c.final = now.Add(time.Second), false }
	launching := func(c *tracked) { c.calling, c.changedAt, c.final = true, ago(4*time.Minute), false }
	working := func(c *tracked) { c.unfinished, c.changedAt, c.final = true, ago(4*time.Minute), false }
	stuck := func(slow time.Duration) func(*tracked) {
		return func(c *tracked) { c.calling, c.changedAt, c.slowAt = true, ago(6*time.Minute), ago(slow) }
	}
	stuckWorking := func(slow time.Duration) func(*tracked) {
		return func(c *tracked) { c.unfinished, c.changedAt, c.slowAt = true, ago(6*time.Minute), ago(slow) }
	}
	for _, tt := range []struct {
		name          string
		c             *tracked
		changed       bool
		wantDue, wake bool
	}{
		{"asks again", child(func(c *tracked) { c.again = true }), false, true, false},
		{"in its window, a change", child(window), true, true, true},
		{"in its window, no change", child(window), false, false, true},
		{"being launched, a change", child(launching), true, true, false},
		{"being launched, no change", child(launching), false, false, false},
		{"working, a change", child(working), true, true, false},
		{"stuck, not final-exported", child(func(c *tracked) { stuck(time.Hour)(c); c.final = false }), false, true, true},
		{"stuck, a change within a minute", child(stuck(30 * time.Second)), true, false, false},
		{"stuck, a change after a minute", child(stuck(61 * time.Second)), true, true, false},
		{"stuck, no change after a minute", child(stuck(61 * time.Second)), false, false, false},
		{"done, a change", child(nil), true, false, false},
		{"done, not final-exported", child(func(c *tracked) { c.final = false }), false, true, true},
		{"done, its export failed", child(func(c *tracked) { c.final, c.failed = false, true }), false, false, false},
		{"failed, not final-exported, a change", child(func(c *tracked) { c.final, c.failed = false, true }), true, true, false},
		{"failed after its final export, a change", child(func(c *tracked) { c.failed = true }), true, true, false},
		{"failed after its final export, no change", child(func(c *tracked) { c.failed = true }), false, false, false},
		{"stuck working, a change within a minute", child(stuckWorking(30 * time.Second)), true, false, false},
		{"stuck working, a change after a minute", child(stuckWorking(61 * time.Second)), true, true, false},
		{"exactly stuckAfter, calling, a change", child(func(c *tracked) { c.calling, c.changedAt, c.slowAt = true, ago(stuckAfter), ago(30*time.Second) }), true, false, false},
		{"exactly stuckEvery since slowAt, a change", child(stuck(stuckEvery)), true, true, false},
		{"at the end of its window", child(func(c *tracked) { c.activeUntil = now }), false, false, false},
	} {
		if got := due(tt.c, now, tt.changed); got != tt.wantDue {
			t.Errorf("%s: due = %v, want %v", tt.name, got, tt.wantDue)
		}
		if got := wake(tt.c, now); got != tt.wake {
			t.Errorf("%s: wake = %v, want %v", tt.name, got, tt.wake)
		}
	}
	// The root: a poll asks for its export in its window only.
	if !wake(&tracked{activeUntil: now.Add(time.Second)}, now) || wake(&tracked{}, now) {
		t.Error("the root is woken outside its window, or not in it")
	}
	// An export of an active subagent is not its final one; of an inactive
	// one it is, and a stuck one's notes when (for stuckEvery).
	c := child(func(c *tracked) { window(c); c.final = true })
	if exported(c, now); c.final {
		t.Error("an export in its window was taken as its final one")
	}
	c = child(func(c *tracked) { stuck(time.Hour)(c); c.final = false })
	if exported(c, now); !c.final || !c.slowAt.Equal(now) {
		t.Errorf("a stuck subagent's export: final %v, slowAt %v; want final, now", c.final, c.slowAt)
	}
	c = child(func(c *tracked) { stuckWorking(time.Hour)(c); c.final = false })
	if exported(c, now); !c.final || !c.slowAt.Equal(now) {
		t.Errorf("a stuck working subagent's export: final %v, slowAt %v; want final, now", c.final, c.slowAt)
	}
	c = child(func(c *tracked) { c.final = false })
	if exported(c, now); !c.final || !c.slowAt.Equal(ago(time.Hour)) {
		t.Errorf("a done subagent's export: final %v, slowAt %v; want final, unchanged", c.final, c.slowAt)
	}
}
