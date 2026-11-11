package sessionsource

import (
	"fmt"
	"syscall"
)

// parks reports whether the transcript is closed at its end (park): Windows
// refuses a rename over a file another process has open, so a transcript
// the agent may replace by a rename is parked. One the agent never replaces
// (Transcript.NeverReplaced) stays open between reads: reopening it at each
// wake is most of a session's cost here (antivirus scans every open).
func (s *source) parks() bool { return !s.t.NeverReplaced }

// samePath reports a transcript kept open between reads that is no longer
// at its path. Held open, it can't be renamed over (Windows refuses that),
// and its handle shares deletion: a delete, or a rename over it with POSIX
// semantics, unlinks it, which its link count shows without opening the
// path.
func (s *source) samePath() error {
	rc, err := s.f.SyscallConn()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	var d syscall.ByHandleFileInformation
	var infoErr error
	if err := rc.Control(func(fd uintptr) { infoErr = syscall.GetFileInformationByHandle(syscall.Handle(fd), &d) }); err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	if infoErr != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, infoErr)
	}
	if d.NumberOfLinks == 0 {
		return s.changedf("it was deleted or replaced at its path")
	}
	return nil
}
