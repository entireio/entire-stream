package streamcmd

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// statusWriter prints prefixed status lines, one at a time: to the
// terminal (stderr), or, while the agent runs, to a log file. Lines that mean
// streaming stopped are also kept for the summary when they went to the log.
type statusWriter struct {
	mu           sync.Mutex
	w            io.Writer // the terminal
	agent        string    // the agent's name, "Claude"
	program      string    // its program, "claude"
	notStreaming string    // its refusals' prefix (agent.notStreaming)
	log          *os.File  // non-nil while the agent runs
	dir          *os.Root  // the log's directory, while the agent runs
	logPath      string
	logSize      int64
	logErr       error    // the log couldn't be written: lines are dropped
	serious      []string // lines that went to the log and mean streaming stopped
}

func newStatusWriter(w io.Writer, a *agent) *statusWriter {
	return &statusWriter{w: w, agent: a.name, program: a.program, notStreaming: a.notStreaming}
}

func (s *statusWriter) line(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logPath == "" {
		fmt.Fprintln(s.w, statusPrefix+msg)
		return
	}
	if s.stopsStreaming(msg) && len(s.serious) < 32 {
		s.serious = append(s.serious, msg)
	}
	s.dropStale(msg)
	s.writeLog(time.Now().Format(time.RFC3339) + " " + msg + "\n")
}

func (s *statusWriter) printf(format string, args ...any) { s.line(fmt.Sprintf(format, args...)) }

// toLog sends the lines to path (appended, 0600) until toTerminal. It
// fails, keeping the lines on the terminal, when path can't be opened: its
// directory or path itself is a symbolic link (refused), or it can't be
// created.
func (s *statusWriter) toLog(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Dir(path)
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("inspect the status log's directory: %w", err)
	}
	if info.Mode().Type() != fs.ModeDir {
		return fmt.Errorf("%s must be a real directory (symbolic links are refused)", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open %s: %w", dir, err)
	}
	s.dir, s.logPath = root, path
	s.openLog()
	if s.log == nil {
		err := s.logErr
		s.closeLog()
		return err
	}
	return nil
}

// toTerminal sends the lines to the terminal again.
func (s *statusWriter) toTerminal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLog()
}

func (s *statusWriter) closeLog() {
	if s.log != nil {
		_ = s.log.Close()
		s.log = nil
	}
	if s.dir != nil {
		_ = s.dir.Close()
		s.dir = nil
	}
	s.logPath = ""
}

// openLog opens the log for appending, never through a symbolic link.
func (s *statusWriter) openLog() {
	name := filepath.Base(s.logPath)
	if info, err := s.dir.Lstat(name); err == nil && !info.Mode().IsRegular() {
		s.logErr = fmt.Errorf("%s is not a regular file (symbolic links are refused); remove it", s.logPath)
		return
	}
	f, err := s.dir.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE|noFollow, 0o600)
	if err != nil {
		s.logErr = err
		return
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		s.logErr = err
		return
	}
	s.log, s.logSize = f, info.Size()
}

// writeLog appends text, moving a log over maxLogBytes to <log>.1 first.
func (s *statusWriter) writeLog(text string) {
	if s.log != nil && s.logSize+int64(len(text)) > maxLogBytes {
		_ = s.log.Close()
		s.log = nil
		// Rename replaces the name itself, never a link's target.
		name := filepath.Base(s.logPath)
		if err := s.dir.Rename(name, name+".1"); err != nil {
			s.logErr = err
		}
		s.openLog()
	}
	if s.log == nil {
		return
	}
	n, err := s.log.WriteString(text)
	s.logSize += int64(n)
	if err != nil {
		s.logErr = err
	}
}

// dropStale drops the kept lines that msg, a stream's start ("Streaming
// <agent> session <id>", after a retry), makes untrue: that session's own
// start failures and every refusal of the agent's file (agents with a
// notStreaming prefix follow one session).
func (s *statusWriter) dropStale(msg string) {
	id, ok := strings.CutPrefix(msg, "Streaming "+s.agent+" session ")
	if !ok {
		return
	}
	s.serious = slices.DeleteFunc(s.serious, func(l string) bool {
		return strings.Contains(l, "session "+id+": cannot start its stream") || (s.notStreaming != "" && strings.HasPrefix(l, s.notStreaming))
	})
}

// stopsStreaming tells the status lines that mean a stream, or all of
// them, stopped (as opposed to retries and progress).
func (s *statusWriter) stopsStreaming(msg string) bool {
	if s.notStreaming != "" && strings.Contains(msg, s.notStreaming) {
		return true
	}
	for _, m := range []string{" stopped: ", "streaming stopped", livestream.ErrUnauthorized.Error(), "cannot start its stream", "were not all sent", "Gave up sending"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// summary prints, once streaming stopped, each streamed session's delivery
// from the checkout's stream state, the lines that meant streaming stopped
// while the agent ran, and where the full log is (logPath, "" when there is
// none).
func (s *statusWriter) summary(ids []string, repo, logPath string) {
	s.mu.Lock()
	serious, logErr := s.serious, s.logErr
	s.mu.Unlock()
	if len(ids) == 0 {
		s.printf("no %s session was streamed", s.agent)
	}
	saved, _ := readSaved(repo) //nolint:errcheck // an unreadable state shows as unknown below
	for _, id := range ids {
		e, ok := saved[id]
		switch {
		case !ok:
			s.printf("session %s: delivery unknown", id)
		case e.Closed:
			s.printf("session %s: closed, %d events acked", id, e.LastAck)
		default:
			s.printf("session %s: open (the next run or attach resumes it), %d of %d events acked", id, e.LastAck, e.LastSeq)
		}
	}
	for _, msg := range serious {
		s.line(msg)
	}
	switch {
	case logPath == "": // nothing went to a log
	case logErr != nil:
		s.printf("the status log %s could not be written: %v", logPath, logErr)
	default:
		s.printf("status while %s ran: %s", s.program, logPath)
	}
}
