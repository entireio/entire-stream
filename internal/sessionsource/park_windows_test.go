package sessionsource

import (
	"errors"
	"os"
	"strings"
	"testing"
)

// A transcript kept open between reads (NeverReplaced) that is deleted
// meanwhile (its handle shares deletion) is no longer the one to read: the
// next read reports it, as a parked one's reopen would.
func TestKeptTranscriptDeletedIsSeen(t *testing.T) {
	data := readFixture(t, fixtures[0])
	path := writeTemp(t, data)
	tr := fileTranscript(path)
	tr.NeverReplaced = true
	s := newTestSource(t, tr)
	drain(t, s)
	if s.f == nil {
		t.Fatal("the transcript was closed at its end, want it kept open")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Next(); !errors.Is(err, ErrTranscriptShrunk) || !strings.Contains(err.Error(), "deleted") {
		t.Fatalf("Next after the transcript was deleted: %v, want ErrTranscriptShrunk (deleted)", err)
	}
}
