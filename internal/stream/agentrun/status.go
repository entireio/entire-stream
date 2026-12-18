package agentrun

import (
	"cmp"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// Status writes the status lines, one at a time and timestamped, to
// the session's log only: the terminal (stderr) gets no status, so nothing
// lands in the agent's TUI and a run that went well prints nothing. Lines
// written before the log opened are kept (the first maxEarlyLines) and
// start it, so the log records the whole run. Lines that mean streaming
// stopped are also kept for the summary, the one time the terminal hears
// from it: when something went wrong.
type Status struct {
	mu      sync.Mutex
	w       io.Writer // the terminal, for the summary's problems only
	agent   string    // the agent's name, "Claude" or "Pi"
	program string    // its program, "claude" or "pi"
	// resumer is who resumes a stream left open, for the summary: "the next
	// run" ("" too), or Attach's "attaching again".
	resumer string
	// notStreaming starts the agent's lines refusing its session's file
	// (e.g. pi.NotStreaming), which reach the summary; "" for none.
	notStreaming string
	log          *os.File // non-nil from toLog until the summary
	dir          *os.Root // the log's directory, while it is open
	logPath      string
	logSize      int64
	logErr       error                       // the log couldn't be written: lines are dropped
	ended        bool                        // endLog ended the log: later lines are dropped
	began        time.Time                   // streaming started (baseline)
	before       map[string]livestream.Saved // the stream state then, to count this run's events
	early        []string                    // timestamped lines from before the log opened
	first        time.Time                   // when the first of them was written
	serious      []string                    // lines that mean streaming stopped
	keepRefusals bool                        // KeepRefusals: a start leaves notStreaming lines
	repo         string                      // the checkout streamed (baseline), whose state names this run's sessions
}

// NewStatus is the status of a run of agent (its name in status lines, e.g.
// "Pi") whose program is program ("pi"; its logs are named after it), with
// the summary's problems written to w. notStreaming starts the agent's lines
// refusing its session's file, which mean streaming stopped; "" for an agent
// whose refusals don't (Claude's concern subagents and linked transcripts).
func NewStatus(w io.Writer, agent, program, notStreaming string) *Status {
	return &Status{w: w, agent: agent, program: program, notStreaming: notStreaming}
}

// maxEarlyLines bounds the lines kept for a log that opens later.
const maxEarlyLines = 256

func (s *Status) Line(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	if stopsStreaming(msg, s.notStreaming) && len(s.serious) < 32 {
		s.serious = append(s.serious, msg)
	}
	s.dropStale(msg)
	if s.logPath == "" {
		if s.first.IsZero() {
			s.first = time.Now()
		}
		if len(s.early) < maxEarlyLines {
			s.early = append(s.early, stamped(msg))
		}
		return
	}
	s.writeLog(stamped(msg))
}

func (s *Status) Printf(format string, args ...any) { s.Line(fmt.Sprintf(format, args...)) }

// toLog opens path (appended, 0600) as the session's log, starting it with
// the lines written so far. It fails when path can't be opened: its
// directory or path itself is a symbolic link (refused), or it can't be
// created; the lines are then kept for a later toLog.
func (s *Status) toLog(path string) error {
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
		s.logErr = nil
		return err
	}
	// The run's part starts with the build and pid, so a log every run of the
	// session appends to tells its runs apart, and a log sent as feedback
	// says which build produced it.
	// It is stamped when the run's first line was, not when the log opened
	// (for a new session, once the agent wrote its file), so the lines kept
	// until then follow it in time order.
	at := time.Now()
	if !s.first.IsZero() {
		at = s.first
	}
	s.writeLog(stampedAt(at, fmt.Sprintf("entire-stream %s (pid %d): %s", Version(), os.Getpid(), runStarted)))
	for _, l := range s.early {
		s.writeLog(l)
	}
	s.early, s.first = nil, time.Time{}
	return nil
}

// endLog ends this run's part of the log (runEnded) and the log: later
// lines are dropped. s.mu is held.
func (s *Status) endLog() {
	if s.log != nil {
		s.writeLog(stamped(runEnded))
	}
	s.closeLog()
	s.ended = true
}

func (s *Status) closeLog() {
	if s.log != nil {
		_ = debug.SetCrashOutput(nil, debug.CrashOptions{}) //nolint:errcheck // nil never fails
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
func (s *Status) openLog() {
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
	// A crash (a panic, a fatal error) writes its stack here as well as to
	// stderr, where the agent's TUI would draw over it: the log says why
	// the run ended. Best effort: the log works without it.
	_ = debug.SetCrashOutput(f, debug.CrashOptions{}) //nolint:errcheck // best effort
}

// writeLog appends text, moving a log over maxLogBytes to <log>.1 first.
func (s *Status) writeLog(text string) {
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

// KeepRefusals keeps the agent's refusals (its notStreaming lines) in the
// summary when a stream starts: for an agent whose refusals concern other
// files or sessions than the one streaming (Codex: a continuation left
// out, another session of the folder), which a start doesn't make untrue.
func (s *Status) KeepRefusals() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keepRefusals = true
}

// dropStale drops the kept lines that msg, a stream's start ("Streaming
// <agent> session <id>", after a retry), makes untrue: that session's own
// start failures and, for an agent that follows one session (Pi, Droid,
// Cursor: notStreaming, without KeepRefusals), every refusal of its file.
func (s *Status) dropStale(msg string) {
	rest, ok := strings.CutPrefix(msg, "Streaming ")
	if !ok {
		return
	}
	agent, id, ok := strings.Cut(rest, " session ")
	if !ok {
		return
	}
	s.serious = slices.DeleteFunc(s.serious, func(l string) bool {
		return strings.Contains(l, "session "+id+": cannot start its stream") ||
			(s.notStreaming != "" && !s.keepRefusals && agent == s.agent && strings.HasPrefix(l, s.notStreaming))
	})
}

// stopsStreaming tells the status lines that mean a stream, or all of
// them, stopped (as opposed to retries and progress); notStreaming is the
// agent's (NewStatus).
func stopsStreaming(msg, notStreaming string) bool {
	if notStreaming != "" && strings.Contains(msg, notStreaming) {
		return true
	}
	for _, m := range []string{" stopped: ", "streaming stopped", livestream.ErrUnauthorized.Error(), "cannot start its stream", "were not all sent", "Gave up sending"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// baseline records when streaming starts and the checkout's stream state
// then, so the summary counts what this run delivered.
func (s *Status) baseline(repo string) {
	saved, _ := ReadSaved(repo) //nolint:errcheck // unreadable: every acked event counts as this run's
	s.mu.Lock()
	defer s.mu.Unlock()
	s.began, s.before, s.repo = time.Now(), saved, repo
}

// Summary writes to the log, once streaming stopped, each streamed
// session's delivery from the checkout's stream state; then it ends the log.
// The terminal gets the problems, and where the log is when there are any
// (the lines that meant streaming stopped, a session whose delivery is
// unknown, or left open when the agent's exit should have closed it, or with
// events not acked (the next run resumes it), and a log that couldn't be
// written), then, last, a closing line per root session whose own stream
// went well (its subagents counted in it, whatever theirs did: theirs are
// among the problems), what this run delivered and how long it streamed
// (closeLine).
func (s *Status) Summary(ids []string, repo string) {
	if len(ids) == 0 {
		s.Printf("no %s session was streamed", s.agent)
	}
	s.mu.Lock()
	began, before := s.began, s.before
	s.mu.Unlock()
	var problems []string
	type tally struct {
		events, resent, subagents int64
		closed, problem           bool // the root's own
	}
	tallies := map[string]*tally{}
	var roots []string
	saved, _ := ReadSaved(repo) //nolint:errcheck // an unreadable state shows as unknown below
	resumer := cmp.Or(s.resumer, "the next run")
	for _, id := range ids {
		root, _, sub := strings.Cut(id, ":agent:")
		t := tallies[root]
		if t == nil {
			t = &tally{}
			tallies[root] = t
			roots = append(roots, root)
		}
		if sub {
			t.subagents++
		}
		e, ok := saved[id]
		var msg string
		switch {
		case !ok:
			msg = fmt.Sprintf("session %s: delivery unknown", id)
		case e.Closed:
			msg = fmt.Sprintf("session %s: closed, %s acked", id, eventCount(e.LastAck))
		case e.LastAck < e.LastSeq:
			msg = fmt.Sprintf("session %s: open, %d of %d events acked (%s sends the rest)", id, e.LastAck, e.LastSeq, resumer)
		default:
			msg = fmt.Sprintf("session %s: open (%s resumes it), %s acked", id, resumer, eventCount(e.LastAck))
		}
		if !ok || !e.Closed {
			problems = append(problems, msg)
			t.problem = t.problem || !sub
		}
		if ok {
			events, resent := delivered(e, before[id])
			t.events += events
			t.resent += resent
			if !sub {
				t.closed = e.Closed
			}
		}
		s.Line(msg)
	}
	var closing []string
	for _, root := range roots {
		if t := tallies[root]; !t.problem {
			closing = append(closing, closeLine(s.program, root, t.events, t.resent, t.subagents, time.Since(began), t.closed))
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	problems = append(slices.Clone(s.serious), problems...)
	logPath, logErr := s.logPath, s.logErr
	for _, l := range closing {
		s.writeLog(stamped(l))
	}
	s.endLog()
	if logErr != nil {
		problems = append(problems, fmt.Sprintf("the status log %s could not be written: %v", logPath, logErr))
	}
	for _, msg := range problems {
		fmt.Fprintln(s.w, msg)
	}
	if len(problems) > 0 && logPath != "" && logErr == nil {
		fmt.Fprintln(s.w, "details: "+logPath)
	}
	for _, msg := range closing {
		fmt.Fprintln(s.w, msg)
	}
}

// delivered is how many of now's events this run delivered: those acked
// since before, the same stream's state when the run started, or all of
// them on a stream the run started; resent is how many of those a session
// closed before had sent already (its new stream, which a closed one gets,
// sends it again from seq 1): the closed stream's events but its last,
// session.close, whose seq is a new event on the new stream. Only a stream
// closed before counts: a new stream started for another reason (a format
// change, a transcript rewritten) reads its transcript afresh, its events
// not the earlier stream's, and none is said resent (the line never says
// "0 resent", so it claims nothing of them).
func delivered(now, before livestream.Saved) (events, resent int64) {
	switch {
	case before.StreamID == now.StreamID:
		return max(0, now.LastAck-before.LastAck), 0
	case before.Closed:
		return now.LastAck, max(0, min(now.LastAck, before.LastAck-1))
	}
	return now.LastAck, 0
}

// eventCount is "1 event" or "<n> events".
func eventCount(n int64) string {
	if n == 1 {
		return "1 event"
	}
	return fmt.Sprintf("%d events", n)
}

// closeLine is the terminal's closing line for program's session id, which
// went well: what this run delivered (its subagents' included, and those
// sent again of a session closed before), in how long, and, when it is,
// that the stream is closed (one left open, for the next run, is not said:
// that only confused).
func closeLine(program, id string, events, resent, subagents int64, took time.Duration, closed bool) string {
	what := eventCount(events)
	var including []string
	switch subagents {
	case 0:
	case 1:
		including = append(including, "1 subagent's")
	default:
		including = append(including, fmt.Sprintf("%d subagents'", subagents))
	}
	if resent > 0 {
		including = append(including, fmt.Sprintf("%d resent", resent))
	}
	if len(including) > 0 {
		what += " (including " + strings.Join(including, " and ") + ")"
	}
	took = max(took.Round(time.Second), 0)
	if closed {
		return fmt.Sprintf("streamed %s:%s: %s delivered in %v; the stream is closed", program, id, what, took)
	}
	return fmt.Sprintf("stopped streaming %s:%s: %s delivered in %v", program, id, what, took)
}
