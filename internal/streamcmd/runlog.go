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

// keepLogs is how many runs' status logs are kept, the newest, besides
// those of runs still running.
const keepLogs = 10

// logName is a run's status log in logsDir, <UTC start>-<pid>-<program>.log,
// or that log moved aside (.1).
var logName = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{3}Z-([0-9]+)-[a-z]+\.log(\.1)?$`)

// oldLogs are the status log (and the log moved aside) that builds before
// the per-run logs shared in stateDir; nothing writes them now.
var oldLogs = []string{"stream.log", "stream.log.1"}

// runLog is the status log of this run of program, started at start: a
// file of its own in logsDir, so runs on the same checkout at once (claude
// and pi, or two sessions) never write to or move aside each other's log.
// It first removes an earlier build's oldLogs and the logs of the runs
// before the newest keepLogs whose process has exited, so logs don't pile
// up.
func runLog(repo, program string, start time.Time) (string, error) {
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
	name := fmt.Sprintf("%s-%d-%s.log", start.UTC().Format("20060102T150405.000Z"), os.Getpid(), program)
	return filepath.Join(repo, logsDir, name), nil
}

// pruneLogs removes, in the logs folder opened as dir, the logs (and those
// moved aside) of the runs before the newest keepLogs whose process is no
// longer running. Names sort by start; a run still running keeps its log
// whatever its age. It is best effort: a log it can't remove stays.
func pruneLogs(dir *os.Root) {
	f, err := dir.Open(".")
	if err != nil {
		return
	}
	names, _ := f.Readdirnames(-1) //nolint:errcheck // best effort: prune what was read
	_ = f.Close()
	var runs []string
	for _, n := range names {
		if logName.MatchString(n) {
			runs = append(runs, strings.TrimSuffix(n, ".1"))
		}
	}
	slices.Sort(runs)
	runs = slices.Compact(runs)
	for _, run := range runs[:max(0, len(runs)-keepLogs)] {
		pid, err := strconv.Atoi(logName.FindStringSubmatch(run)[1])
		if err == nil && processRunning(pid) {
			continue
		}
		_ = dir.Remove(run)        //nolint:errcheck // best effort
		_ = dir.Remove(run + ".1") //nolint:errcheck // best effort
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
