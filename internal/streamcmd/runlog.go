package streamcmd

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// keepLogs is how many sessions' status logs are kept, the most recently
// written, besides those of sessions being streamed (liveHolder).
const keepLogs = 10

// A run's trace lines in its session's log: runStarted (after the build
// and pid) starts its part, runEnded ends it.
const (
	runStarted = "streaming started"
	runEnded   = "streaming ended"
)

// logID is a session ID that names its log; a session with no ID yet (a new
// Pi or Droid session, whose ID comes with its file) or one that is not a
// plain file name has none until it has one.
var logID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// sessionLog is a status log in logsDir, <program>-<session ID>.log.
var sessionLog = regexp.MustCompile(`^[a-z]+-([A-Za-z0-9][A-Za-z0-9._-]*)\.log$`)

// runLog is the status log of program's session sessionID in logsDir, ""
// when sessionID can't name one (logID): one per session, which each run of
// it appends to (the session's stream state lock, taken before, keeps two
// runs of one session from running at once). It first removes the logs
// beyond the newest keepLogs whose session no run streams (pruneLogs), so
// logs don't pile up.
func runLog(repo, program, sessionID string) (string, error) {
	if !logID.MatchString(sessionID) {
		return "", nil
	}
	dir, err := openStateDir(repo, logsDir)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	pruneLogs(dir, repo)
	return filepath.Join(repo, logsDir, program+"-"+sessionID+".log"), nil
}

// pruneLogs removes, in the logs folder opened as dir, the session logs
// (and those moved aside) beyond the keepLogs most recently written, except
// those of a session being streamed (liveHolder, in repo's stream state),
// whatever their age. A run of an earlier build writes no holder record: its
// log can go while it streams, which loses only its later lines. It is best
// effort: a log it can't remove stays.
func pruneLogs(dir *os.Root, repo string) {
	f, err := dir.Open(".")
	if err != nil {
		return
	}
	names, _ := f.Readdirnames(-1) //nolint:errcheck // best effort: prune what was read
	_ = f.Close()
	type log struct {
		name, id string
		modified time.Time
	}
	var logs []log
	for _, n := range names {
		m := sessionLog.FindStringSubmatch(n)
		info, err := dir.Lstat(n)
		if m != nil && err == nil && info.Mode().IsRegular() {
			logs = append(logs, log{name: n, id: m[1], modified: info.ModTime()})
		}
	}
	if len(logs) <= keepLogs {
		return
	}
	slices.SortFunc(logs, func(a, b log) int { return b.modified.Compare(a.modified) })
	streams, _ := openStreams(repo) //nolint:errcheck // unreadable: no session is known to stream
	if streams != nil {
		defer streams.Close()
	}
	for _, l := range logs[keepLogs:] {
		if streams != nil {
			if _, live := liveHolder(streams, l.id); live {
				continue
			}
		}
		_ = dir.Remove(l.name)        //nolint:errcheck // best effort
		_ = dir.Remove(l.name + ".1") //nolint:errcheck // best effort
	}
}

// liveHolder is who streams session id now, by its stream state lock's
// record in streams: a holder whose process is running. ok is false when
// none does (or an earlier build's, which writes no record).
func liveHolder(streams *os.Root, id string) (livestream.Holder, bool) {
	h, ok := livestream.ReadHolder(streams, id)
	return h, ok && processRunning(h.PID)
}

// toSessionLog opens the log (runLog) of s.program's session sessionID as
// this run's, unless it has one already or ended: for attach, which runs
// no agent, for a new Pi or Droid session once its ID is known (launch opens
// the others' when the agent starts), and for a run refused the session. An
// ID that names no log opens none: the lines stay kept until one does.
func (s *statusWriter) toSessionLog(repo, sessionID string) error {
	s.mu.Lock()
	done := s.logPath != "" || s.ended
	s.mu.Unlock()
	if done {
		return nil
	}
	path, err := runLog(repo, s.program, sessionID)
	if err != nil || path == "" {
		return err
	}
	if err := s.toLog(path); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	return nil
}

// stamped is msg as a log line: timestamped now, ending the line.
func stamped(msg string) string { return stampedAt(time.Now(), msg) }

// stampedAt is msg as a log line stamped at.
func stampedAt(at time.Time, msg string) string {
	return at.Format(time.RFC3339) + " " + strings.TrimSuffix(msg, "\n") + "\n"
}
