package streamcmd

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// keepLogs is how many sessions' status logs are kept, the most recently
// written, besides those a run still writes.
const keepLogs = 10

// logID is a session ID that names its log as it is; another (none yet, or
// one that is not a plain file name) names a pending log instead.
var logID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// sessionLog is a status log in logsDir: <program>-<session ID>.log, or
// <program>-new-<pid>.log for a session with no ID yet (pendingLog), or
// either moved aside (.1).
var sessionLog = regexp.MustCompile(`^[a-z]+-[A-Za-z0-9][A-Za-z0-9._-]*\.log(\.1)?$`)

// pendingLog is the log of a run whose session has no ID yet; nameLog
// renames it once the session starts streaming.
var pendingLog = regexp.MustCompile(`^([a-z]+)-new-[0-9]+\.log$`)

// legacyLog is a status log of an earlier build, one per run,
// <UTC start>-<pid>-<program>.log, or that log moved aside (.1).
var legacyLog = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{3}Z-([0-9]+)-[a-z]+\.log(\.1)?$`)

// oldLogs are the status log (and the log moved aside) that builds before
// the per-run logs shared in stateDir; nothing writes them now.
var oldLogs = []string{"stream.log", "stream.log.1"}

// logFile is the name of the status log of program's session sessionID,
// or of a pending log for this process when the ID can't name a file (""
// for a new Pi or Droid session, whose ID comes with its file).
func logFile(program, sessionID string) string {
	if logID.MatchString(sessionID) {
		return program + "-" + sessionID + ".log"
	}
	return program + "-new-" + strconv.Itoa(os.Getpid()) + ".log"
}

// runLog is the status log of program's session sessionID in logsDir: one
// per session, which each run of it appends to (the session's stream state
// lock, taken before, keeps two runs of one session from running at once).
// Runs of other sessions on the same checkout at once (claude and pi, or two
// sessions) never write to or move aside each other's log. It first removes
// an earlier build's oldLogs and legacy logs, and the logs beyond the newest
// keepLogs that no run is writing, so logs don't pile up.
func runLog(repo, program, sessionID string) (string, error) {
	state, err := openStateDir(repo, stateDir)
	if err != nil {
		return "", err
	}
	removeOldLogs(state)
	_ = state.Close()
	dir, err := openStateDir(repo, logsDir)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	pruneLogs(dir)
	return filepath.Join(repo, logsDir, logFile(program, sessionID)), nil
}

// pruneLogs removes, in the logs folder opened as dir, the session logs
// (and those moved aside) beyond the keepLogs most recently written, except
// one a run is writing (it holds the log's lock), whatever its age; and an
// earlier build's per-run logs whose process is no longer running. It is
// best effort: a log it can't remove stays.
func pruneLogs(dir *os.Root) {
	f, err := dir.Open(".")
	if err != nil {
		return
	}
	names, _ := f.Readdirnames(-1) //nolint:errcheck // best effort: prune what was read
	_ = f.Close()
	type log struct {
		name     string // without .1
		modified time.Time
	}
	var logs []log
	seen := map[string]int{}
	for _, n := range names {
		if m := legacyLog.FindStringSubmatch(n); m != nil {
			if pid, err := strconv.Atoi(m[1]); err != nil || !processRunning(pid) {
				_ = dir.Remove(n) //nolint:errcheck // best effort
			}
			continue
		}
		if !sessionLog.MatchString(n) {
			continue
		}
		info, err := dir.Lstat(n)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		base := strings.TrimSuffix(n, ".1")
		i, ok := seen[base]
		if !ok {
			i = len(logs)
			seen[base] = i
			logs = append(logs, log{name: base})
		}
		if info.ModTime().After(logs[i].modified) {
			logs[i].modified = info.ModTime()
		}
	}
	slices.SortFunc(logs, func(a, b log) int { return b.modified.Compare(a.modified) })
	for _, l := range logs[min(len(logs), keepLogs):] {
		removeIdleLog(dir, l.name)
	}
}

// removeOldLogs removes oldLogs from the state folder opened as dir. It is
// best effort, and a symbolic link is removed, never followed (Remove
// unlinks the name in dir). A run of an earlier build still writing one
// keeps writing to its open file, but no longer under that name.
func removeOldLogs(dir *os.Root) {
	for _, name := range oldLogs {
		_ = dir.Remove(name) //nolint:errcheck // best effort
	}
}

// toSessionLog opens the log (runLog) of s.program's session sessionID as
// this run's: for attach, which runs no agent (launch opens the log itself),
// and for a run refused the session.
func (s *statusWriter) toSessionLog(repo, sessionID string) error {
	path, err := runLog(repo, s.program, sessionID)
	if err != nil {
		return err
	}
	if err := s.toLog(path); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	return nil
}

// nameLog renames this run's pending log after sessionID, the session it
// streams, once that is known (a new Pi or Droid session's ID comes with
// its file), so the log is found by the session. A log already named, an
// ID that can't name a file, or a log of that session already there (it is
// never replaced) leaves the name as it is.
func (s *statusWriter) nameLog(sessionID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dir == nil || !logID.MatchString(sessionID) {
		return
	}
	cur := filepath.Base(s.logPath)
	m := pendingLog.FindStringSubmatch(cur)
	if m == nil {
		return
	}
	named := logFile(m[1], sessionID)
	if _, err := s.dir.Lstat(named); err == nil {
		s.writeLog(fmt.Sprintf("%s %s is there already; this run's log stays %s\n", time.Now().Format(time.RFC3339), named, cur))
		return
	}
	if err := s.dir.Rename(cur, named); err != nil {
		return
	}
	_ = s.dir.Rename(cur+".1", named+".1") //nolint:errcheck // there is rarely one
	s.logPath = filepath.Join(filepath.Dir(s.logPath), named)
}
