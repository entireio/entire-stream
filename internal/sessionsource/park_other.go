//go:build !windows

package sessionsource

import (
	"fmt"
	"os"
)

// parks reports whether the transcript is closed at its end (park). Not
// here: a file open elsewhere doesn't stop an agent's rename over it, so
// the transcript stays open between reads, and the next read checks its
// path first (wake).
func (s *source) parks() bool { return false }

// samePath reports a transcript replaced at its path while kept open
// between reads (an agent's rename over it, a delete and create): the file
// at the path is opened, as resume would, and compared with the one read.
func (s *source) samePath() error {
	cur, err := s.t.Open()
	if err != nil {
		return &openError{fmt.Errorf("sessionsource: reopening transcript of session %s: %w", s.t.SessionID, err)}
	}
	info, err := cur.Stat()
	_ = cur.Close()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	held, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	if !os.SameFile(held, info) {
		return s.changedf("a different file is at its path now")
	}
	return nil
}
