package streamcmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	testRepoID = "01M5CMNQ3J4T730J7VG190KSD0"
	claudeCmd  = "claude"
)

// checkout is a new git checkout, away from the developer's git config and
// home. Tests using it don't run in parallel: git inherits the environment.
func checkout(t *testing.T) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	return dir
}

func TestParseClaudeFlags(t *testing.T) {
	t.Parallel()
	o, err := parseClaudeFlags([]string{"--context", "localhost:8180", "--", "-p", "hi there", resumeOption, badID}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if o.context != "localhost:8180" {
		t.Fatalf("options = %+v", o)
	}
	if want := []string{"-p", "hi there", resumeOption, badID}; !slices.Equal(o.args, want) {
		t.Fatalf("claude args = %q, want %q", o.args, want)
	}
	for _, removed := range []string{"--no-launch", "--install-hooks", "--cwd", "--claude", "--claude-config-dir", "--api", "--repo-id", "--entire", "--viewer"} {
		if _, err := parseClaudeFlags([]string{removed, "x"}, io.Discard); err == nil {
			t.Errorf("%s is still accepted", removed)
		}
	}
	if _, err := parseClaudeFlags([]string{"-p", "x"}, io.Discard); err == nil {
		t.Fatal("a claude flag before -- was accepted")
	}
}

// script writes an executable shell script into a new directory.
func script(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// fakeEntire prints a token for `entire [--context X] auth token`.
func fakeEntire(t *testing.T) string {
	t.Helper()
	return script(t, "entire", `for a in "$@"; do [ "$a" = token ] && { echo tok-SECRET-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2`+"\n")
}

// liveEnv is the environment `entire stream` runs in: the current folder is
// dir, a fake entire and fakeClaude (unless "") are first on PATH, Claude's
// home is home (and Droid's is inside it), Cursor's environment is cleared,
// and the stream goes to api, as ENTIRE_STREAM_API and ENTIRE_STREAM_REPO_ID
// say. Tests using it don't run in parallel.
func liveEnv(t *testing.T, dir, fakeClaude, api, home string) {
	t.Helper()
	path := filepath.Dir(fakeEntire(t))
	if fakeClaude != "" {
		path = filepath.Dir(fakeClaude) + string(os.PathListSeparator) + path
	}
	t.Setenv("PATH", path+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(claudeHomeEnv, home)
	t.Setenv(droidHomeEnv, filepath.Join(home, "factory-home")) // never the developer's own
	cursorEnv(t)                                                // never the developer's Cursor folders
	t.Setenv(apiEnv, api)
	t.Setenv(repoIDEnv, testRepoID)
	t.Setenv("TMPDIR", shortTempDir(t)) // the heads-up socket's folder, never the developer's
	t.Setenv("XDG_RUNTIME_DIR", "")     // nor Linux's runtime folder
	t.Chdir(dir)
}

// claudeCommand is `entire stream claude` on dir with fake as claude, a fake
// entire and an unreachable API (no session starts, so nothing is sent).
func claudeCommand(t *testing.T, dir, fake string) []string {
	t.Helper()
	liveEnv(t, dir, fake, "http://127.0.0.1:1", filepath.Join(t.TempDir(), "claude-home"))
	return []string{claudeCmd}
}

// runFakeClaude runs `entire stream claude` with a fake claude that reports
// its arguments and its stdin, then exits with code.
func runFakeClaude(t *testing.T, dir, code string) (stdout, stderr string, err error) {
	t.Helper()
	fake := script(t, "claude", `printf 'args:'; for a in "$@"; do printf ' [%s]' "$a"; done; echo
cat
echo to-stderr >&2
exit `+code+"\n")
	var out, errout bytes.Buffer
	err = Run(t.Context(), append(claudeCommand(t, dir, fake), "--no-heads-up", "--", "-p", "a b"), strings.NewReader("from-stdin\n"), &out, &errout)
	return out.String(), errout.String(), err
}

// claude's exit code, arguments and stdio pass through, with a new session
// ID; the state directory is kept out of git through info/exclude.
func TestClaudePassesItsExitCodeAndStdio(t *testing.T) {
	dir := checkout(t)
	stdout, stderr, err := runFakeClaude(t, dir, "7")
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 7 {
		t.Fatalf("err = %v, want claude's exit code 7", err)
	}
	if want := regexp.MustCompile(`^args: \[--session-id\] \[[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\] \[-p\] \[a b\]\nfrom-stdin\n$`); !want.MatchString(stdout) {
		t.Fatalf("stdout = %q, want %s", stdout, want)
	}
	if !strings.Contains(stderr, "to-stderr") || strings.Contains(stderr, "SECRET") {
		t.Fatalf("stderr = %q", stderr)
	}
	exclude, err := os.ReadFile(filepath.Join(dir, ".git", "info", "exclude"))
	if err != nil || !strings.Contains(string(exclude), "\n"+excludeRule+"\n") {
		t.Fatalf("info/exclude = %q, %v", exclude, err)
	}
	if out, err := exec.CommandContext(t.Context(), "git", "-C", dir, "status", "--porcelain", "--untracked-files=all").CombinedOutput(); err != nil || len(out) != 0 {
		t.Fatalf("git status = %q, %v; want clean", out, err)
	}

	if _, _, err := runFakeClaude(t, dir, "0"); err != nil {
		t.Fatalf("exit 0: err = %v", err)
	}
}

// A session another observer streams is refused before claude starts,
// saying what to do; another session of the same checkout still streams.
func TestSecondObserverOfASessionFailsWithWhatToDo(t *testing.T) {
	dir := checkout(t)
	const id = "66666666-6666-4666-8666-666666666666"
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(dir, streamsDir)})
	defer held.Close()
	if err := held.Claim(id); err != nil {
		t.Fatal(err)
	}
	ran := filepath.Join(t.TempDir(), "ran")
	fake := script(t, "claude", "touch '"+ran+"'\n")
	err := Run(t.Context(), append(claudeCommand(t, dir, fake), "--", "--resume", id), strings.NewReader(""), io.Discard, io.Discard)
	want := fmt.Sprintf("session %s is already being streamed by pid %d: stop that one first, or stream another session", id, os.Getpid()) // held here, by this process
	if !errors.Is(err, livestream.ErrSessionLocked) || err.Error() != want {
		t.Fatalf("err = %v, want the lock error and what to do", err)
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran: %v", err)
	}

	if err := Run(t.Context(), claudeCommand(t, dir, fake), strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatalf("a new session beside the held one: %v", err)
	}
	if _, err := os.Stat(ran); err != nil {
		t.Fatalf("claude did not run for a new session: %v", err)
	}
}

// An API URL the token may not go to fails before claude starts.
func TestPlainHTTPToARemoteHostFailsBeforeClaude(t *testing.T) {
	dir := checkout(t)
	ran := filepath.Join(t.TempDir(), "ran")
	fake := script(t, "claude", "touch '"+ran+"'\n")
	args := claudeCommand(t, dir, fake)
	t.Setenv(apiEnv, "http://example.com")
	err := Run(t.Context(), args, strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, entireapi.ErrAPIURLRefused) || !strings.Contains(err.Error(), `"http://example.com" uses plain http`) {
		t.Fatalf("err = %v, want the refused API URL", err)
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran: %v", err)
	}
}

// With the CLI's .entire/.gitignore, no exclude rule is added.
func TestCLIGitignoreNeedsNoExcludeRule(t *testing.T) {
	dir := checkout(t)
	if err := os.MkdirAll(filepath.Join(dir, ".entire"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".entire", ".gitignore"), []byte("tmp/\nsettings.local.json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runFakeClaude(t, dir, "0"); err != nil {
		t.Fatal(err)
	}
	exclude, err := os.ReadFile(filepath.Join(dir, ".git", "info", "exclude"))
	if err != nil || strings.Contains(string(exclude), excludeRule) {
		t.Fatalf("info/exclude = %q, %v; want no %s rule", exclude, err, excludeRule)
	}
	out, err := exec.CommandContext(t.Context(), "git", "-C", dir, "status", "--porcelain", "--untracked-files=all").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "?? .entire/.gitignore" {
		t.Fatalf("git status = %q, %v; want only the CLI's .gitignore", out, err)
	}
}

// syncBuffer is one buffer shared by stdout and stderr, so their order is
// kept.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// No status line reaches the terminal, before, while or after claude runs:
// they go to the session's log, which starts with the build's version and
// records the whole run (its session starting, the summary after claude's
// exit).
func TestNoStatusWhileClaudeRuns(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	r := writingClaude(t, dir, api, `echo START
printf '%s\n' "$LINE" > "$TRANSCRIPT"
for i in $(seq 200); do grep -rqs 'Streaming Claude session' "$LOGS" && break; sleep 0.05; done
echo END
`)
	var term syncBuffer
	err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term)
	if err != nil {
		t.Fatal(err)
	}
	out := term.String()
	if !regexp.MustCompile(`^START\nEND\nstreamed claude:[0-9a-f-]+: [0-9]+ events delivered in [0-9]+s; the stream is closed\n$`).MatchString(out) {
		t.Fatalf("terminal = %q, want claude's output, then the closing line only", out)
	}
	args := r.agentArgs(t)
	i := slices.Index(args, "--session-id")
	if i < 0 || i+1 == len(args) {
		t.Fatalf("claude ran with %q, want a --session-id", args)
	}
	logPath := checkRunLog(t, dir, out, claudeBinName, args[i+1])
	if data, err := os.ReadFile(logPath); err != nil || !strings.Contains(string(data), "Streaming Claude session") || !strings.Contains(string(data), ": closed, ") {
		t.Fatalf("status log = %q, %v; want the session's start", data, err)
	}
}

// statusLogs returns what the checkout dir's status logs hold, all of them
// (and those moved aside) one after the other: where every status line goes.
func statusLogs(t *testing.T, dir string) string {
	t.Helper()
	logs := filepath.Join(dir, logsDir)
	entries, err := os.ReadDir(logs)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(logs, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		all.Write(data)
	}
	return all.String()
}

// checkRunLog checks that the run of program on the checkout dir, which
// printed out, printed no status (it went well), and that its log is in the
// checkout's logs folder, named after the session (<program>-<id>.log),
// private and starts with the build's version and the run's pid. It returns
// the log's path.
func checkRunLog(t *testing.T, dir, out, program, sessionID string) string {
	t.Helper()
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "details: ") {
		t.Errorf("the run printed status:\n%s", out)
	}
	logPath := filepath.Join(repo, logsDir, program+"-"+sessionID+".log")
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("the session's log: %v", err)
	}
	if first, _, _ := strings.Cut(string(data), "\n"); !strings.Contains(first, " entire-stream "+Version()+" (pid ") {
		t.Errorf("status log starts %q, want the build's version", first)
	}
	if info, err := os.Stat(logPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("status log mode: %v %v", info, err)
	}
	return logPath
}

// The log moves aside past maxLogBytes, and lines that mean streaming
// stopped are kept for the summary.
func TestStatusLogRotatesAndKeepsStops(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "stream.log")
	var term bytes.Buffer
	s := &statusWriter{w: &term, agent: "Claude", program: claudeBinName}
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", 1000)
	for range 1100 {
		s.line(long)
	}
	s.line("live stream s1 stopped: refused")
	if term.Len() != 0 {
		t.Fatalf("terminal got %d bytes while logging", term.Len())
	}
	for _, p := range []string{path, path + ".1"} {
		if info, err := os.Stat(p); err != nil || info.Size() > maxLogBytes {
			t.Fatalf("%s: %v %v", p, info, err)
		}
	}
	s.summary(nil, t.TempDir(), false)
	if !strings.Contains(term.String(), "live stream s1 stopped: refused") {
		t.Fatalf("summary = %q", term.String())
	}
}

// Lines written before the log opens (a resumed session starts streaming
// before the agent does) start it, after the version; lines while and after
// the agent ran follow, and the summary ends the log. None reaches the
// terminal: the run went well.
func TestStatusLogRecordsTheWholeRun(t *testing.T) {
	t.Parallel()
	const started = "Streaming Claude session c1"
	path := filepath.Join(t.TempDir(), "run.log")
	var term bytes.Buffer
	s := &statusWriter{w: &term, agent: "Claude", program: claudeBinName}
	s.line(started)
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	s.line("while claude runs")
	s.line("after claude exited")
	s.summary(nil, t.TempDir(), false)
	s.line("after the summary")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, l := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		_, msg, _ := strings.Cut(l, " ") // drop the timestamp
		got = append(got, msg)
	}
	want := []string{fmt.Sprintf("entire-stream %s (pid %d): %s", Version(), os.Getpid(), runStarted), started, "while claude runs", "after claude exited", "no Claude session was streamed", runEnded}
	if !slices.Equal(got, want) {
		t.Errorf("log lines = %q, want %q", got, want)
	}
	if term.Len() != 0 {
		t.Errorf("terminal = %q, want nothing", term.String())
	}
}

// A log that opens only once the agent wrote its file (a new Pi, Droid,
// Cursor or Codex session) still reads in time order: its header is stamped
// when the run's first line was, not when the log opened.
func TestStatusLogOpenedLateStaysInOrder(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "run.log")
	s := &statusWriter{w: io.Discard, agent: "Codex", program: "codex"}
	s.line("Waiting for the new session's file")
	time.Sleep(1100 * time.Millisecond) // the log's stamps are whole seconds
	s.line("Found the new session")
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var stamps []string
	for _, l := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		stamp, _, _ := strings.Cut(l, " ")
		stamps = append(stamps, stamp)
	}
	if !slices.IsSorted(stamps) || len(stamps) != 3 || stamps[0] != stamps[1] {
		t.Errorf("log stamps = %q, want the header stamped as the first line and all in order", stamps)
	}
}

// A problem (a stream stopped) reaches the terminal after the run, with
// where the log is; the lines that went well don't.
func TestSummaryPrintsProblemsOnly(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "claude-c1.log")
	var term bytes.Buffer
	s := &statusWriter{w: &term, agent: "Claude", program: claudeBinName}
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	s.line("Streaming Claude session c1")
	s.line("live stream c1 stopped: session_too_large")
	s.summary(nil, t.TempDir(), false)
	want := "live stream c1 stopped: session_too_large\n" + "details: " + path + "\n"
	if term.String() != want {
		t.Errorf("terminal = %q, want %q", term.String(), want)
	}
}

// A stream that starts after a retry takes its start failures, and for Pi,
// Droid and Cursor their refusals, out of the summary; another session's
// stay.
func TestSummaryDropsFailuresAStartRetried(t *testing.T) {
	t.Parallel()
	var term bytes.Buffer
	s := &statusWriter{w: &term, agent: "Claude", program: claudeBinName}
	logPath := filepath.Join(t.TempDir(), "stream.log")
	if err := s.toLog(logPath); err != nil {
		t.Fatal(err)
	}
	for _, l := range []string{
		"Claude session c1: cannot start its stream: state locked",
		"Claude session c2: cannot start its stream: state locked",
		"Not streaming Pi session file /x: the first entry is not a Pi session header.",
		"Not streaming Pi session p1: cannot start its stream: state locked",
		"Not streaming Droid session file /d: the first line is not a Droid session header.",
		"Not streaming Cursor session k1 (/x): it is a symbolic link or not a regular file.",
		"Streaming Claude session c1",
		"Streaming Pi session p1",
		"Streaming Droid session d1",
		"Streaming Cursor session k1",
	} {
		s.line(l)
	}
	s.summary(nil, filepath.Join(t.TempDir(), "none.json"), false)
	out := term.String()
	if strings.Contains(out, "c1: cannot start") || strings.Contains(out, "Not streaming Pi") || strings.Contains(out, "Not streaming Droid") ||
		strings.Contains(out, "Not streaming Cursor") || !strings.Contains(out, "c2: cannot start") {
		t.Errorf("summary keeps a retried start's failures, or drops another session's:\n%s", out)
	}
}

// A Pi, Droid or Cursor refusal reaches the summary; Claude's "Not streaming"
// lines (a subagent past the limit, a linked transcript) don't, as before Pi.
func TestStopsStreamingKeepsPiRefusals(t *testing.T) {
	t.Parallel()
	for msg, want := range map[string]bool{
		"Not streaming Pi session file /x: it is a symbolic link or not a regular file.":                 true,
		"Not streaming Pi session file /x: the first entry is not a Pi session header.":                  true,
		"Not streaming Pi session file /x: its header names session b, not a.":                           true,
		"Not streaming Droid session file /x: the first line is not a Droid session header.":             true,
		"Not streaming Cursor session k1 (/x): it is a symbolic link or not a regular file.":             true,
		"Not streaming Claude session abc: its transcript is not a regular file (symlinks are refused).": false,
		"Not streaming more Claude subagents of session abc: the limit is 256.":                          false,
		"retrying in 2s": false,
		// The heads-up's lines: server data, and its own stop.
		`heads-up: "bob"'s live session also edited "notes/why it stopped: a.md" 3 min ago and is still running. (session o1)`: false,
		"heads-up off: overlaps of session s1: " + livestream.ErrUnauthorized.Error():                                          false,
		"heads-up: cannot ask for overlaps (retrying): Gave up sending":                                                        false,
	} {
		if got := stopsStreaming(msg); got != want {
			t.Errorf("stopsStreaming(%q) = %v, want %v", msg, got, want)
		}
	}
}

// The heads-up's lines stay in the log: the summary doesn't report them as
// the stream failing, however their server data reads.
func TestSummaryLeavesOutTheHeadsUp(t *testing.T) {
	t.Parallel()
	var term bytes.Buffer
	s := &statusWriter{w: &term, agent: "Claude", program: claudeBinName}
	if err := s.toLog(filepath.Join(t.TempDir(), "stream.log")); err != nil {
		t.Fatal(err)
	}
	s.line(`heads-up: "bob"'s live session also edited "notes/why it stopped: a.md" 3 min ago and is still running. (session o1)`)
	s.line("heads-up off: overlaps of session s1: " + livestream.ErrUnauthorized.Error())
	s.summary(nil, filepath.Join(t.TempDir(), "none.json"), false)
	if out := term.String(); strings.Contains(out, "heads-up") {
		t.Fatalf("the summary reports the heads-up:\n%s", out)
	}
}
