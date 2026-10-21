package streamcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

const testRepoID = "01M5CMNQ3J4T730J7VG190KSD0"

func TestParseClaudeFlags(t *testing.T) {
	t.Parallel()
	o, err := parseClaudeFlags([]string{"--api", "http://localhost:8082", "--install-hooks", "--", "-p", "hi there", "--resume", "abc"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if o.api != "http://localhost:8082" || !o.install || o.claude != "claude" || o.entire != "entire" {
		t.Fatalf("options = %+v", o)
	}
	if want := []string{"-p", "hi there", "--resume", "abc"}; !slices.Equal(o.args, want) {
		t.Fatalf("claude args = %q, want %q", o.args, want)
	}
	if _, err := parseClaudeFlags([]string{"--no-launch", "--", "-p", "x"}, io.Discard); err == nil {
		t.Fatal("--no-launch accepted claude arguments")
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

// claudeCommand is `entire stream claude` on dir with fake as claude, a fake
// entire and an unreachable API (no session starts, so nothing is sent).
func claudeCommand(t *testing.T, dir, fake string) []string {
	t.Helper()
	return []string{
		"claude", cwdFlag, dir, "--install-hooks", "--entire", fakeEntire(t), "--claude", fake,
		"--api", "http://127.0.0.1:1", "--repo-id", testRepoID, "--claude-config-dir", filepath.Join(t.TempDir(), "claude-home"),
	}
}

// runFakeClaude runs `entire stream claude` with a fake claude that reports
// its arguments, its stdin and whether it was opted in, then exits with code.
func runFakeClaude(t *testing.T, dir, code string) (stdout, stderr string, err error) {
	t.Helper()
	fake := script(t, "claude", `case "$ENTIRE_STREAM" in http://127.0.0.1:*/live-hook#*) echo opted-in;; *) echo "not opted in";; esac
printf 'args:'; for a in "$@"; do printf ' [%s]' "$a"; done; echo
cat
echo to-stderr >&2
exit `+code+"\n")
	var out, errout bytes.Buffer
	err = Run(t.Context(), append(claudeCommand(t, dir, fake), "--", "-p", "a b"), strings.NewReader("from-stdin\n"), &out, &errout, false)
	return out.String(), errout.String(), err
}

// claude's exit code, arguments and stdio pass through, opted in; the state
// directory is kept out of git through info/exclude.
func TestClaudeRunsOptedInAndPassesItsExitCode(t *testing.T) {
	dir := checkout(t)
	stdout, stderr, err := runFakeClaude(t, dir, "7")
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 7 {
		t.Fatalf("err = %v, want claude's exit code 7", err)
	}
	if want := "opted-in\nargs: [-p] [a b]\nfrom-stdin\n"; stdout != want {
		t.Fatalf("stdout = %q, want %q", stdout, want)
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
	if _, err := os.Stat(filepath.Join(dir, hookState)); err != nil {
		t.Fatalf("hook state: %v", err)
	}

	if _, _, err := runFakeClaude(t, dir, "0"); err != nil {
		t.Fatalf("exit 0: err = %v", err)
	}
}

// A second observer on the checkout fails before claude starts, saying what
// to do.
func TestSecondObserverFailsWithWhatToDo(t *testing.T) {
	dir := checkout(t)
	held := livestream.NewClient(livestream.Config{StatePath: filepath.Join(dir, streamState)})
	defer held.Close()
	if err := held.Err(); err != nil {
		t.Fatal(err)
	}
	ran := filepath.Join(t.TempDir(), "ran")
	fake := script(t, "claude", "touch '"+ran+"'\n")
	err := Run(t.Context(), claudeCommand(t, dir, fake), strings.NewReader(""), io.Discard, io.Discard, false)
	if !errors.Is(err, livestream.ErrStateLocked) || !strings.Contains(err.Error(), "entire stream claude --no-launch") {
		t.Fatalf("err = %v, want the lock error and what to do", err)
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

// `entire stream hook` sends to the live stream's receiver for a
// /live-hook value and to the ACP observer's otherwise, printing nothing.
func TestHookDispatchesOnTheReceiverPath(t *testing.T) {
	type delivery struct{ path, kind string }
	got := make(chan delivery, 4)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			Kind string `json:"kind"`
		}
		_ = json.NewDecoder(r.Body).Decode(&e) //nolint:errcheck // an empty kind fails the test
		got <- delivery{r.URL.Path, e.Kind}
		w.WriteHeader(http.StatusAccepted)
	})}
	go func() { _ = srv.Serve(ln) }() //nolint:errcheck // closed below
	defer srv.Close()
	token := strings.Repeat("a", 64)
	payload := `{"session_id":"s1","transcript_path":"/t/s1.jsonl","cwd":"/repo","hook_event_name":"UserPromptSubmit","prompt":"PRIVATE"}`
	for path, wantKind := range map[string]string{"/live-hook": "UserPromptSubmit", "/hook": "TurnStart"} {
		t.Setenv("ENTIRE_STREAM", "http://"+ln.Addr().String()+path+"#"+token)
		var out, errout bytes.Buffer
		if err := Run(t.Context(), []string{"hook"}, strings.NewReader(payload), &out, &errout, false); err != nil || out.Len()+errout.Len() != 0 {
			t.Fatalf("%s: err %v, output %q %q", path, err, out.String(), errout.String())
		}
		select {
		case d := <-got:
			if d.path != path || !strings.EqualFold(d.kind, wantKind) {
				t.Fatalf("delivered %+v, want path %s kind %s", d, path, wantKind)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: nothing delivered", path)
		}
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

// While claude runs no status line reaches the terminal: a status line
// caused meanwhile (a refused hook) goes to the log, and the summary follows
// claude's exit.
func TestNoStatusWhileClaudeRuns(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("needs curl for the fake claude's hook")
	}
	dir := checkout(t)
	fake := script(t, "claude", `echo START
curl -s -o /dev/null -H "Authorization: Bearer ${ENTIRE_STREAM#*#}" -d '{"repo":"/elsewhere","sessionId":"s1","transcript":"/t/s1.jsonl","kind":"SessionStart"}' "${ENTIRE_STREAM%%#*}"
sleep 1
echo END
`)
	var term syncBuffer
	err := Run(t.Context(), claudeCommand(t, dir, fake), strings.NewReader(""), &term, &term, false)
	if err != nil {
		t.Fatal(err)
	}
	out := term.String()
	before, rest, ok1 := strings.Cut(out, "START\n")
	during, after, ok2 := strings.Cut(rest, "END\n")
	if !ok1 || !ok2 || during != "" {
		t.Fatalf("terminal output while claude ran: %q (all: %q)", during, out)
	}
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(repo, statusLog)
	if !strings.Contains(before, logPath) || !strings.Contains(after, "status while claude ran: "+logPath) {
		t.Fatalf("the log path is not announced before and after claude:\n%s", out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil || !strings.Contains(string(data), "Refused a hook event") {
		t.Fatalf("status log = %q, %v; want the refused hook", data, err)
	}
	if info, err := os.Stat(logPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("status log mode: %v %v", info, err)
	}
}

// The log moves aside past maxLogBytes, and lines that mean streaming
// stopped are kept for the summary.
func TestStatusLogRotatesAndKeepsStops(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "stream.log")
	var term bytes.Buffer
	s := &statusWriter{w: &term}
	s.toLog(path)
	long := strings.Repeat("x", 1000)
	for range 1100 {
		s.line(long)
	}
	s.line("live stream s1 stopped: refused")
	s.toTerminal()
	if term.Len() != 0 {
		t.Fatalf("terminal got %d bytes while logging", term.Len())
	}
	for _, p := range []string{path, path + ".1"} {
		if info, err := os.Stat(p); err != nil || info.Size() > maxLogBytes {
			t.Fatalf("%s: %v %v", p, info, err)
		}
	}
	s.summary(nil, filepath.Join(t.TempDir(), "none.json"), path)
	if !strings.Contains(term.String(), "live stream s1 stopped: refused") {
		t.Fatalf("summary = %q", term.String())
	}
}

// agent-help (text and --json) and `claude -h` document `entire stream
// claude` and every one of its flags.
func TestClaudeHelpNamesEveryFlag(t *testing.T) {
	t.Parallel()
	run := func(args ...string) string {
		var out, errout bytes.Buffer
		if err := Run(t.Context(), args, strings.NewReader(""), &out, &errout, false); err != nil {
			t.Fatalf("%q: %v", args, err)
		}
		return out.String() + errout.String() // -h writes to stderr
	}
	const agentHelp, claudeHelp = "agent-help", "claude -h"
	text, h := run(agentHelp), run(strings.Fields(claudeHelp)...)
	var decoded struct {
		Help string `json:"help"`
	}
	if err := json.Unmarshal([]byte(run(agentHelp, "--json")), &decoded); err != nil {
		t.Fatal(err)
	}
	var names []string
	claudeFlags(&claudeOptions{}, io.Discard).VisitAll(func(f *flag.Flag) { names = append(names, f.Name) })
	for name, help := range map[string]string{agentHelp: text, agentHelp + " --json": decoded.Help, claudeHelp: h} {
		if !strings.Contains(help, "entire stream claude") || !strings.Contains(help, "stream.log") {
			t.Errorf("%s does not describe entire stream claude:\n%s", name, help)
		}
		for _, f := range names {
			// agent-help writes --flag; the flag package's -h writes -flag.
			if !strings.Contains(help, "--"+f+" ") && !strings.Contains(help, "  -"+f+" ") && !strings.Contains(help, "  -"+f+"\n") {
				t.Errorf("%s does not document --%s", name, f)
			}
		}
	}
}
