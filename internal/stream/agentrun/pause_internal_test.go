package agentrun

import (
	"errors"
	"os"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// A pause is recorded once: the call that makes the record gives it; one
// that finds it made (racing, or later) doesn't.
func TestRememberNew(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if made, err := rememberNew(root, "p"); err != nil || !made {
		t.Fatalf("first: %v %v", made, err)
	}
	if made, err := rememberNew(root, "p"); err != nil || made {
		t.Errorf("second: %v %v, want it found", made, err)
	}
}

// A pause that can't be recorded fails the check open; the pauses the call
// recorded for other families before it go too (never shown, they would
// keep those families from ever pausing).
func TestPausesGoWhenOneCantBeRecorded(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	calls := 0
	pauseRecord = func(dir *os.Root, name string) (bool, error) {
		calls++
		if calls == 2 {
			return false, errors.New("disk full")
		}
		return rememberNew(dir, name)
	}
	t.Cleanup(func() { pauseRecord = rememberNew })
	c := EditCheck{Agent: "codex", SessionID: "s", Stage: EditPauseOnce}
	ov := []EditOverlap{{File: "a.go", Sessions: []EditSession{{LiveSession: livestream.LiveSession{SessionID: "bob"}}, {LiveSession: livestream.LiveSession{SessionID: "carol"}}}}}
	fams := [][]string{{"bob\x00", "carol\x00"}}
	if _, err := decideEditCheck(root, c, ov, fams); err == nil {
		t.Fatal("a pause that couldn't be recorded didn't fail the check")
	}
	entries, err := os.ReadDir(root.Name())
	if err != nil || len(entries) != 0 {
		t.Errorf("records left: %v (%v)", entries, err)
	}
	pauseRecord = rememberNew
	if got, err := decideEditCheck(root, c, ov, fams); err != nil || len(got) != 1 || len(got[0].Sessions) != 2 {
		t.Errorf("the next call: %+v %v, want both paused", got, err)
	}
}
