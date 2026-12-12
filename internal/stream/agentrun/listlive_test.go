package agentrun_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/entireio/entire-stream/internal/stream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// liveList is entire-api's list route: it answers sessions and records the
// touching paths of each request.
type liveList struct {
	mu    sync.Mutex
	asked []url.Values
}

func newLiveList(t *testing.T, sessions string) (*liveList, string) {
	t.Helper()
	l := &liveList{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions", func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.asked = append(l.asked, r.URL.Query())
		l.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, sessions) //nolint:errcheck // the test fails on what it reads
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return l, srv.URL
}

func (l *liveList) touching() [][]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out [][]string
	for _, q := range l.asked {
		out = append(out, q["touching"])
	}
	return out
}

const (
	editedPath   = "src/a.go"
	givenPath    = "a.go" // editedPath, from src
	liveFlag     = "--live"
	touchingFlag = "--touching"
	jsonFlag     = "--json"
	// contextOption is the login option.
	contextOption = "--context"
)

// liveSessions is a list answer whose login carries a U+202E (a bidi
// override) and whose agent carries a newline.
const liveSessions = `{"sessions":[{"sessionId":"s1","agent":"Claude\nCode","owner":{"login":"b\u202eob","identity":{}},"lastEventAt":"2026-11-09T10:00:00.000Z","touching":["src/a.go"],"open":true}]}`

func listLive(t *testing.T, args ...string) (string, error) {
	t.Helper()
	out, errout, err := listLiveApart(t, args...)
	return out + errout, err
}

// listLiveApart is listLive, its stdout and stderr apart.
func listLiveApart(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errout bytes.Buffer
	err = stream.Run(t.Context(), append([]string{"list"}, args...), strings.NewReader(""), &out, &errout)
	return out.String(), errout.String(), err
}

// writeFiles writes each file (relative to dir) with its folders.
func writeFiles(t *testing.T, dir string, files ...string) {
	t.Helper()
	for _, f := range files {
		path := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// --live --touching with paths asks about them, relative to the checkout
// root from a subfolder; without paths, about the working tree's changes.
// Paths outside the checkout, or that entire-api wouldn't keep, are
// refused before anything is asked.
func TestListLiveTouching(t *testing.T) {
	dir := streamtest.Checkout(t)
	l, api := newLiveList(t, liveSessions)
	writeFiles(t, dir, editedPath, "new file.txt")
	sub := filepath.Join(dir, "src")
	streamtest.LiveEnv(t, sub, "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, err := listLive(t, liveFlag, touchingFlag, givenPath, "../README.md", "./a.go")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	// A header, then the session, every column stripped: the login's
	// U+202E and the agent's newline are dropped.
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 2 || strings.Join(strings.Fields(lines[0]), " ") != "SESSION AGENT OWNER LAST EVENT TOUCHING TASK" {
		t.Fatalf("list printed %q", out)
	}
	// No first prompt: the TASK column says "-".
	if f := strings.Fields(lines[1]); len(f) != 7 || f[0] != "s1" || f[1] != "ClaudeCode" || f[2] != "bob" || f[5] != editedPath || f[6] != "-" || strings.ContainsRune(out, '\u202e') {
		t.Fatalf("list printed %q", out)
	}
	if _, err := listLive(t, liveFlag, touchingFlag); err != nil {
		t.Fatal(err)
	}
	want := [][]string{{editedPath, "README.md"}, {"new file.txt", editedPath}}
	if got := l.touching(); !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("asked about %q, want %q", got, want)
	}
	for _, refused := range [][]string{
		{liveFlag, touchingFlag, "/etc/passwd"},
		{liveFlag, touchingFlag, ".."},
		{liveFlag, touchingFlag, "zw\u200b.go"},
		{liveFlag, givenPath},
	} {
		if out, err := listLive(t, refused...); err == nil {
			t.Errorf("%q was accepted: %s", refused, out)
		}
	}
	if got := len(l.touching()); got != 2 {
		t.Fatalf("a refused list asked the server (%d questions)", got)
	}
}

// The TASK column is each session's first prompt, as people see it: on
// one line, without what could change how it reads, and cut to a width
// that keeps the table readable.
func TestListLiveTask(t *testing.T) {
	long := strings.Repeat("pagination ", 20)
	_, api := newLiveList(t, `{"sessions":[`+
		`{"sessionId":"s1","agent":"Codex","owner":{"login":"ann"},"lastEventAt":"2026-11-09T10:00:00.000Z","firstPrompt":"Add pagination\n\tto the\u202e items API"},`+
		`{"sessionId":"s2","agent":"Codex","owner":{"login":"bob"},"lastEventAt":"2026-11-09T10:00:00.000Z","firstPrompt":"`+long+`"}]}`)
	streamtest.LiveEnv(t, streamtest.Checkout(t), "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, err := listLive(t, liveFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 3 || !strings.HasSuffix(strings.TrimSpace(lines[0]), "TASK") {
		t.Fatalf("list printed %q", out)
	}
	if !strings.HasSuffix(lines[1], "Add pagination to the items API") || strings.ContainsRune(out, '\u202e') {
		t.Fatalf("first prompt shown as %q", lines[1])
	}
	_, rest, ok := strings.Cut(lines[2], "pagination")
	cut := "pagination" + rest
	if !ok || !strings.HasSuffix(cut, "…") || utf8.RuneCountInString(cut) > 60 {
		t.Fatalf("a long first prompt shown as %q (%d runes)", cut, utf8.RuneCountInString(cut))
	}
}

// The paths asked about are in NFC, from the command line and from git
// status (which spells a name as the file system or the index does), so
// they meet the paths files.edited sent.
func TestListLiveTouchingIsNFC(t *testing.T) {
	dir := streamtest.Checkout(t)
	l, api := newLiveList(t, `{"sessions":[]}`)
	const nfd, nfc = "cafe\u0301.go", "caf\u00e9.go"
	writeFiles(t, dir, nfd)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	for _, args := range [][]string{{liveFlag, touchingFlag, nfd}, {liveFlag, touchingFlag}} {
		if out, err := listLive(t, args...); err != nil || !strings.Contains(out, "no live sessions") {
			t.Fatalf("%q: %v\n%s", args, err, out)
		}
	}
	if got := l.touching(); len(got) != 2 || !slices.Equal(got[0], []string{nfc}) || !slices.Equal(got[1], []string{nfc}) {
		t.Fatalf("asked about %q, want %q twice", got, nfc)
	}
}

// With more than 100 changed files, the first 100 are asked about, and
// that is said; a changed file entire-api wouldn't keep is left out, and
// that is said too; no changed files asks nothing.
func TestListLiveTouchingChangedFiles(t *testing.T) {
	dir := streamtest.Checkout(t)
	l, api := newLiveList(t, `{"sessions":[]}`)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	if out, err := listLive(t, liveFlag, touchingFlag); err != nil || !strings.Contains(out, "no files changed") || len(l.touching()) != 0 {
		t.Fatalf("%v, asked %q\n%s", err, l.touching(), out)
	}
	// With --json, stdout stays JSON.
	if out, errout, err := listLiveApart(t, liveFlag, touchingFlag, jsonFlag); err != nil || out != `{"sessions":[]}`+"\n" || !strings.Contains(errout, "no files changed") {
		t.Fatalf("printed %q and %q, %v", out, errout, err)
	}
	var files []string
	for i := range 105 {
		files = append(files, fmt.Sprintf("f%03d.txt", i))
	}
	writeFiles(t, dir, append(files, " lead.txt")...)
	out, err := listLive(t, liveFlag, touchingFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !strings.Contains(out, "105 files changed; asking about the first 100") || !strings.Contains(out, `leaving out " lead.txt"`) {
		t.Fatalf("printed %q", out)
	}
	if got := l.touching(); len(got) != 1 || !slices.Equal(got[0], files[:100]) {
		t.Fatalf("asked about %q", got)
	}
}

// What the table shows of a session without a time, and of a folder asked
// about.
func TestListLiveNoTimeAndAFolder(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := newLiveList(t, `{"sessions":[{"sessionId":"s1","agent":"Claude Code","owner":null,"touching":["src"]}]}`)
	writeFiles(t, dir, editedPath)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, errout, err := listLiveApart(t, liveFlag, touchingFlag, "src")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 2 || strings.Join(strings.Fields(lines[1]), " ") != "s1 Claude Code - - src -" {
		t.Fatalf("printed %q", out)
	}
	if !strings.Contains(errout, `"src" is a folder: only the paths of files match`) {
		t.Fatalf("stderr %q", errout)
	}
}

// git status runs without its optional locks (never the index lock), and
// one that takes too long says what to do instead.
func TestListLiveGitStatus(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := newLiveList(t, `{"sessions":[]}`)
	writeFiles(t, dir, editedPath)
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	argsFile := filepath.Join(t.TempDir(), "git-args")
	fake := streamtest.Script(t, "git", `case " $* " in *" status "*)
	printf '%s\n' "$*" > '`+argsFile+`'
	[ -n "$SLOW_GIT" ] && exec sleep 5;;
esac
exec '`+realGit+`' "$@"
`)
	streamtest.LiveEnv(t, dir, fake, api, filepath.Join(t.TempDir(), "claude-home"))
	if out, err := listLive(t, liveFlag, touchingFlag); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if data, err := os.ReadFile(argsFile); err != nil || !strings.Contains(string(data), "--no-optional-locks status") {
		t.Fatalf("git ran with %q, %v", data, err)
	}
	agentrun.SetGitStatusWait(t, 200*time.Millisecond)
	t.Setenv("SLOW_GIT", "1")
	if _, err := listLive(t, liveFlag, touchingFlag); err == nil || !strings.Contains(err.Error(), "name the paths after --touching") {
		t.Fatalf("a slow git status: %v", err)
	}
}

// --live --json prints the server's items as they came (but for "open");
// --live alone asks about no paths.
func TestListLiveJSON(t *testing.T) {
	dir := streamtest.Checkout(t)
	l, api := newLiveList(t, liveSessions)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, err := listLive(t, liveFlag, jsonFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	var got struct {
		Sessions []map[string]any `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil || len(got.Sessions) != 1 || got.Sessions[0]["agent"] != "Claude\nCode" || got.Sessions[0]["open"] != nil {
		t.Fatalf("printed %s (%v)", out, err)
	}
	// The same values, but a bidi override never reaches the terminal raw.
	if owner, ok := got.Sessions[0]["owner"].(map[string]any); !ok || owner["login"] != "b\u202eob" || strings.ContainsRune(out, '\u202e') || !strings.Contains(out, `\u202e`) {
		t.Fatalf("printed %s", out)
	}
	if asked := l.touching(); len(asked) != 1 || asked[0] != nil {
		t.Fatalf("asked about %q", asked)
	}
	// --live writes nothing in the checkout.
	if _, err := os.Stat(filepath.Join(dir, agentrun.StateDir)); !os.IsNotExist(err) {
		t.Fatalf("--live wrote %s: %v", agentrun.StateDir, err)
	}
	// The live flags need --live; list alone stays local.
	for _, args := range [][]string{{touchingFlag}, {jsonFlag}, {contextOption, "x"}} {
		if _, err := listLive(t, args...); err == nil {
			t.Errorf("%q without --live was accepted", args)
		}
	}
}

// The flags may come after the paths too, as the usage line shows them; a
// path that starts with - comes after -- (or is written ./-x).
func TestListLiveFlagsAfterThePaths(t *testing.T) {
	dir := streamtest.Checkout(t)
	l, api := newLiveList(t, liveSessions)
	writeFiles(t, dir, editedPath, "-dash.go")
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, err := listLive(t, touchingFlag, editedPath, liveFlag, jsonFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !strings.HasPrefix(out, `{"sessions":[`) {
		t.Fatalf("--json after the paths printed %s", out)
	}
	if _, err := listLive(t, liveFlag, touchingFlag, editedPath, "--", "-dash.go"); err != nil {
		t.Fatal(err)
	}
	want := [][]string{{editedPath}, {editedPath, "-dash.go"}}
	if got := l.touching(); !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("asked about %q, want %q", got, want)
	}
	if _, err := listLive(t, liveFlag, touchingFlag, editedPath, "-x"); err == nil || !strings.Contains(err.Error(), "-x") {
		t.Fatalf("an unknown flag after the paths: %v", err)
	}
}

// TASK shows a session's intent, what its agent says it is working on now,
// and its first prompt only when it has none or its intent cleans to
// nothing; --json passes intent through.
func TestListLiveTaskShowsIntent(t *testing.T) {
	_, api := newLiveList(t, `{"sessions":[`+
		`{"sessionId":"s1","agent":"Codex","owner":{"login":"ann"},"lastEventAt":"2026-11-09T10:00:00.000Z","firstPrompt":"continue","intent":"Retry uploads with backoff"},`+
		`{"sessionId":"s2","agent":"Claude Code","owner":{"login":"bob"},"lastEventAt":"2026-11-09T10:00:00.000Z","firstPrompt":"Add a dry-run flag"},`+
		`{"sessionId":"s3","agent":"Codex","owner":{"login":"cy"},"lastEventAt":"2026-11-09T10:00:00.000Z","firstPrompt":"Fix the flaky test","intent":" \u202e "}]}`)
	streamtest.LiveEnv(t, streamtest.Checkout(t), "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, err := listLive(t, liveFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	rows := map[string]string{}
	for _, line := range strings.Split(strings.TrimSuffix(out, "\n"), "\n")[1:] {
		if f := strings.Fields(line); len(f) > 0 {
			rows[f[0]] = line
		}
	}
	for id, want := range map[string]string{
		"s1": "Retry uploads with backoff",
		"s2": "Add a dry-run flag",
		"s3": "Fix the flaky test",
	} {
		if !strings.HasSuffix(rows[id], want) {
			t.Errorf("%s row is %q, want it to end %q", id, rows[id], want)
		}
	}
	js, err := listLive(t, liveFlag, jsonFlag)
	if err != nil || !strings.Contains(js, `"intent":"Retry uploads with backoff"`) {
		t.Fatalf("--json: %v\n%s", err, js)
	}
}
