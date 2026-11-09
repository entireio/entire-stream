package claude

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
	"testing"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func TestParseClaudeFlags(t *testing.T) {
	t.Parallel()
	o, err := parseClaudeFlags([]string{"--context", "localhost:8180", "--", "-p", "hi there", resumeOption, badID}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if o.Context != "localhost:8180" {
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

// claudeEnv is the environment of `entire stream claude` on dir with fake
// as claude, a fake entire and an unreachable API (no session starts, so
// nothing is sent).
func claudeEnv(t *testing.T, dir, fake string) {
	t.Helper()
	streamtest.LiveEnv(t, dir, fake, "http://127.0.0.1:1", filepath.Join(t.TempDir(), "claude-home"))
}

// runFakeClaude runs `entire stream claude` with a fake claude that reports
// its arguments and its stdin, then exits with code.
func runFakeClaude(t *testing.T, dir, code string) (stdout, stderr string, err error) {
	t.Helper()
	fake := streamtest.Script(t, "claude", `printf 'args:'; for a in "$@"; do printf ' [%s]' "$a"; done; echo
cat
echo to-stderr >&2
exit `+code+"\n")
	var out, errout bytes.Buffer
	claudeEnv(t, dir, fake)
	err = Run(t.Context(), []string{"--", "-p", "a b"}, strings.NewReader("from-stdin\n"), &out, &errout)
	return out.String(), errout.String(), err
}

// claude's exit code, arguments and stdio pass through, with a new session
// ID; the state directory is kept out of git through info/exclude.
func TestClaudePassesItsExitCodeAndStdio(t *testing.T) {
	dir := streamtest.Checkout(t)
	stdout, stderr, err := runFakeClaude(t, dir, "7")
	var exit *agentrun.ExitCodeError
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
	if err != nil || !strings.Contains(string(exclude), "\n"+agentrun.ExcludeRule+"\n") {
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
	dir := streamtest.Checkout(t)
	const id = "66666666-6666-4666-8666-666666666666"
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(dir, agentrun.StreamsDir)})
	defer held.Close()
	if err := held.Claim(id); err != nil {
		t.Fatal(err)
	}
	ran := filepath.Join(t.TempDir(), "ran")
	fake := streamtest.Script(t, "claude", "touch '"+ran+"'\n")
	claudeEnv(t, dir, fake)
	err := Run(t.Context(), []string{"--", "--resume", id}, strings.NewReader(""), io.Discard, io.Discard)
	want := fmt.Sprintf("session %s is already being streamed by pid %d: stop that one first, or stream another session", id, os.Getpid()) // held here, by this process
	if !errors.Is(err, livestream.ErrSessionLocked) || err.Error() != want {
		t.Fatalf("err = %v, want the lock error and what to do", err)
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran: %v", err)
	}

	claudeEnv(t, dir, fake)
	if err := Run(t.Context(), nil, strings.NewReader(""), io.Discard, io.Discard); err != nil {
		t.Fatalf("a new session beside the held one: %v", err)
	}
	if _, err := os.Stat(ran); err != nil {
		t.Fatalf("claude did not run for a new session: %v", err)
	}
}

// An API URL the token may not go to fails before claude starts.
func TestPlainHTTPToARemoteHostFailsBeforeClaude(t *testing.T) {
	dir := streamtest.Checkout(t)
	ran := filepath.Join(t.TempDir(), "ran")
	fake := streamtest.Script(t, "claude", "touch '"+ran+"'\n")
	claudeEnv(t, dir, fake)
	t.Setenv(agentrun.APIEnv, "http://example.com")
	err := Run(t.Context(), nil, strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, entireapi.ErrAPIURLRefused) || !strings.Contains(err.Error(), `"http://example.com" uses plain http`) {
		t.Fatalf("err = %v, want the refused API URL", err)
	}
	if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("claude ran: %v", err)
	}
}

// With the CLI's .entire/.gitignore, no exclude rule is added.
func TestCLIGitignoreNeedsNoExcludeRule(t *testing.T) {
	dir := streamtest.Checkout(t)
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
	if err != nil || strings.Contains(string(exclude), agentrun.ExcludeRule) {
		t.Fatalf("info/exclude = %q, %v; want no %s rule", exclude, err, agentrun.ExcludeRule)
	}
	out, err := exec.CommandContext(t.Context(), "git", "-C", dir, "status", "--porcelain", "--untracked-files=all").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "?? .entire/.gitignore" {
		t.Fatalf("git status = %q, %v; want only the CLI's .gitignore", out, err)
	}
}

// No status line reaches the terminal, before, while or after claude runs:
// they go to the session's log, which starts with the build's version and
// records the whole run (its session starting, the summary after claude's
// exit).
func TestNoStatusWhileClaudeRuns(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `echo START
printf '%s\n' "$LINE" > "$TRANSCRIPT"
for i in $(seq 200); do grep -rqs 'Streaming Claude session' "$LOGS" && break; sleep 0.05; done
echo END
`)
	var term streamtest.SyncBuffer
	err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term)
	if err != nil {
		t.Fatal(err)
	}
	out := term.String()
	if !regexp.MustCompile(`^START\nEND\nstreamed claude:[0-9a-f-]+: [0-9]+ events delivered in [0-9]+s; the stream is closed\n$`).MatchString(out) {
		t.Fatalf("terminal = %q, want claude's output, then the closing line only", out)
	}
	args := r.AgentArgs(t)
	i := slices.Index(args, "--session-id")
	if i < 0 || i+1 == len(args) {
		t.Fatalf("claude ran with %q, want a --session-id", args)
	}
	logPath := streamtest.CheckRunLog(t, dir, out, claudeBinName, args[i+1], agentrun.Version())
	if data, err := os.ReadFile(logPath); err != nil || !strings.Contains(string(data), "Streaming Claude session") || !strings.Contains(string(data), ": closed, ") {
		t.Fatalf("status log = %q, %v; want the session's start", data, err)
	}
}
