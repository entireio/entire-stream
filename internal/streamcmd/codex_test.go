package streamcmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/codex/codextest"
	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	codexCmd   = "codex"
	attachCmd  = "attach"
	listCmd    = "list"
	userSource = "user"
	keyType    = "type"
)

// TestMain hides an installed codex: no test may reach the real Codex or
// its daemon. Whole PATH directories holding a codex are dropped (with
// whatever else they hold); tests that need codex put a fake first on PATH.
// The tools the tests run must still be found.
func TestMain(m *testing.M) {
	var keep []string
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		if _, err := os.Stat(filepath.Join(dir, codexCmd)); err != nil {
			keep = append(keep, dir)
		}
	}
	if err := os.Setenv("PATH", strings.Join(keep, string(os.PathListSeparator))); err != nil {
		panic(err)
	}
	for _, tool := range []string{"git", "curl", "sh"} {
		if _, err := exec.LookPath(tool); err != nil {
			fmt.Fprintf(os.Stderr, "streamcmd tests: %s is not on PATH once the folders holding codex are dropped: %v\n", tool, err)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

// codexEnv is a checkout, a fake ingest, a fake Codex daemon with its
// control socket, and a fake codex on PATH answering for the daemon.
type codexEnv struct {
	repo        string
	in          *ingest
	d           *codextest.Daemon
	control     string
	calls, args string // the fake codex's calls ("$*" per line) and its TUI run's arguments
	marker      string // created when Follow reads the history
}

// newCodexEnv sets up codexEnv. running says whether `codex app-server
// daemon version` reports the daemon; tui is the fake TUI's script (ID set
// to the thread, CTL to the control socket, MARK to the marker).
func newCodexEnv(t *testing.T, running bool, tui string) *codexEnv {
	t.Helper()
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	d := codextest.New(t)
	base := t.TempDir()
	e := &codexEnv{repo: repo, in: in, d: d, control: d.ServeControl(),
		calls: filepath.Join(base, "calls"), args: filepath.Join(base, "args"), marker: filepath.Join(base, "mark")}
	d.OnRequest("thread/turns/list", func(json.RawMessage) []codextest.Notification {
		_ = os.WriteFile(e.marker, nil, 0o600) //nolint:errcheck // the TUI times out without it
		return nil
	})
	version := `printf '{"status":"running","socketPath":"%s"}\n' '` + d.Socket() + `'; exit 0`
	if !running {
		version = `echo '{"status":"notRunning"}'; exit 1`
	}
	fake := script(t, codexCmd, `echo "$*" >> '`+e.calls+`'
case "$1 $2 $3" in
"app-server daemon version") `+version+`;;
"app-server daemon start") exit 0;;
esac
printf '%s\n' "$@" > '`+e.args+`'
ID=`+threadID+`
CTL='`+e.control+`'
MARK='`+e.marker+`'
wait_mark() { i=0; while [ ! -f "$MARK" ] && [ $i -lt 400 ]; do sleep 0.05; i=$((i+1)); done; }
`+tui)
	liveEnv(t, repo, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(piHomeEnv, filepath.Join(base, "pi-home"))
	return e
}

const threadID = "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"

// openTUI is a fake TUI that opens thread ID on the daemon (announcing it
// first with thread/started when started is set, as Codex does), waits
// until Follow read the history, then exits.
func openTUI(started bool) string {
	s := ""
	if started {
		s += `NOW=$(date +%s)
curl -sf --unix-socket "$CTL" -d '{"method":"thread/started","params":{"thread":{"id":"'"$ID"'","cwd":"'"$(pwd -P)"'","createdAt":'"$NOW"',"updatedAt":'"$NOW"',"model":"gpt-test","source":"vscode","threadSource":"user","ephemeral":false}}}' http://x/broadcast || exit 9
`
	}
	s += `curl -sf --unix-socket "$CTL" -X POST "http://x/loaded/$ID" || exit 9
`
	return s + "wait_mark\nexit 0\n"
}

// thread is the session's thread on the fake daemon, run in cwd, with a
// turn of history.
func (e *codexEnv) thread(t *testing.T, cwd string) {
	t.Helper()
	// The TUI creates the thread after launch: a time from launch on, so
	// discovery's poll (thread/read) accepts it whichever second Expect ran
	// in (setup can cross a second boundary before it).
	now := time.Now().Unix() + 60
	e.d.SetThread(codextest.Thread{ID: threadID, CWD: cwd, CreatedAt: now, UpdatedAt: now, Model: "gpt-test",
		Source: json.RawMessage(`"vscode"`), ThreadSource: userSource})
	turn, err := json.Marshal(map[string]any{"id": "t1", "status": "completed", "startedAt": 100, "completedAt": 101,
		"items": []any{map[string]any{keyType: "userMessage", "id": "u1", "content": []any{map[string]any{keyType: "text", "text": "hi"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	e.d.SetHistory(threadID, []json.RawMessage{turn})
}

func (e *codexEnv) codexArgs(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(e.args)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func (e *codexEnv) callLog(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(e.calls)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(data)
}

// assertClosed checks the thread was streamed and closed.
func (e *codexEnv) assertClosed(t *testing.T, term string) {
	t.Helper()
	got := e.in.stored(threadID)
	// No config event here: the model comes with token usage, which this
	// fake daemon doesn't send (the codex package tests it).
	if len(got) < 3 || got[0] != kindOpen || got[len(got)-1] != kindClose || !slices.Contains(got, "records") {
		t.Fatalf("stored %v, want the session opened, records and closed\n%s", got, term)
	}
}

// A new session: Codex runs on the daemon in the checkout, its thread is
// discovered, streamed, and closed when Codex exits.
func TestCodexStreamsANewSession(t *testing.T) {
	e := newCodexEnv(t, true, openTUI(true))
	e.thread(t, e.repo)
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd, "--", "-m", "o3"}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := e.codexArgs(t), []string{codexRemoteOption, codexRemoteAddr, "-C", e.repo, "-m", "o3"}; !slices.Equal(got, want) {
		t.Fatalf("codex ran with %q, want %q", got, want)
	}
	e.assertClosed(t, term.String())
	if !strings.Contains(term.String(), "session "+threadID+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", term.String())
	}
}

// Without thread/started, the loaded-list poll finds the new session.
func TestCodexStreamsANewSessionByPoll(t *testing.T) {
	e := newCodexEnv(t, true, openTUI(false))
	e.thread(t, e.repo)
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())
}

// resume <uuid>: --remote and -C go after resume, in the thread's folder.
func TestCodexResume(t *testing.T) {
	e := newCodexEnv(t, true, openTUI(false))
	sub := filepath.Join(e.repo, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	e.thread(t, sub)
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd, "--", "-m", "o3", codexResume, threadID}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := e.codexArgs(t), []string{"-m", "o3", codexResume, codexRemoteOption, codexRemoteAddr, "-C", sub, threadID}; !slices.Equal(got, want) {
		t.Fatalf("codex ran with %q, want %q", got, want)
	}
	e.assertClosed(t, term.String())
	if !strings.Contains(term.String(), "resuming Codex session "+threadID+" in sub, where it ran") {
		t.Errorf("no resume status line:\n%s", term.String())
	}
}

// resume --last: the folder's newest thread, as resume <uuid>.
func TestCodexResumeLast(t *testing.T) {
	e := newCodexEnv(t, true, openTUI(false))
	e.thread(t, e.repo)
	e.d.SetThreads(codextest.Thread{ID: threadID, CWD: e.repo, UpdatedAt: 100, Source: json.RawMessage(`"cli"`)})
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd, "--", codexResume, "--last"}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := e.codexArgs(t), []string{codexResume, codexRemoteOption, codexRemoteAddr, "-C", e.repo, threadID}; !slices.Equal(got, want) {
		t.Fatalf("codex ran with %q, want %q", got, want)
	}
	e.assertClosed(t, term.String())
}

// Refusals come before codex runs.
func TestCodexRefusals(t *testing.T) {
	e := newCodexEnv(t, true, "exit 0\n")
	for _, args := range [][]string{{codexExecCmd, "hi"}, {codexNoDaemonOption}, {codexResume}, {codexResume, "--last"}} {
		err := Run(t.Context(), append([]string{codexCmd, "--"}, args...), strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
		if err == nil {
			t.Errorf("%q: not refused", args)
		}
	}
	if got := e.codexArgs(t); got != nil {
		t.Fatalf("codex ran with %q", got)
	}
}

// Codex's exit code is the command's.
func TestCodexExitCode(t *testing.T) {
	newCodexEnv(t, true, "exit 4\n")
	var term syncBuffer
	err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term)
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != codexCmd {
		t.Fatalf("err = %v, want codex's exit code 4\n%s", err, term.String())
	}
	if !strings.Contains(term.String(), "no Codex session was streamed") {
		t.Errorf("summary does not say nothing was streamed:\n%s", term.String())
	}
}

// attach codex:<id> streams a loaded thread until Ctrl-C.
func TestCodexAttach(t *testing.T) {
	e := newCodexEnv(t, true, "exit 0\n")
	e.thread(t, e.repo)
	e.d.SetLoaded(threadID)
	ctx, cancel := context.WithCancel(t.Context())
	var term syncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, "codex:" + threadID}, strings.NewReader(""), &term, &term)
	}()
	waitFor(t, "the history", func() bool { return slices.Contains(e.in.stored(threadID), "records") })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("attach: %v\n%s", err, term.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("attach did not stop\n%s", term.String())
	}
	if got := e.in.stored(threadID); slices.Contains(got, kindClose) {
		t.Fatalf("attach closed the stream: %v", got)
	}
	if strings.Contains(e.callLog(t), "start") {
		t.Fatal("attach started the daemon")
	}
}

func TestCodexAttachRefusals(t *testing.T) {
	e := newCodexEnv(t, true, "exit 0\n")
	e.thread(t, e.repo)
	err := Run(t.Context(), []string{attachCmd, "codex:" + threadID}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if err == nil || !strings.Contains(err.Error(), "isn't running on Codex's daemon: resume it in Codex first") {
		t.Fatalf("not loaded: %v", err)
	}
	other := "01a17007-0000-7000-8000-00000000000b"
	err = Run(t.Context(), []string{attachCmd, "codex:" + other}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if !errors.Is(err, codex.ErrUnknownSession) || !strings.Contains(err.Error(), "a plain 'codex' session runs in-process") {
		t.Fatalf("unknown: %v", err)
	}
	if len(e.in.ids()) != 0 {
		t.Fatal("something was streamed")
	}
}

func TestCodexList(t *testing.T) {
	e := newCodexEnv(t, true, "exit 0\n")
	e.d.SetThreads(codextest.Thread{ID: threadID, CWD: e.repo, UpdatedAt: time.Now().Unix(), Source: json.RawMessage(`"cli"`)})
	var out, errout syncBuffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	var row string
	for line := range strings.SplitSeq(out.String(), "\n") {
		if strings.HasPrefix(line, "codex:"+threadID) {
			row = line
		}
	}
	if fields := strings.Fields(row); len(fields) < 5 || fields[1] != "." || fields[4] != "-" {
		t.Fatalf("codex row %q in\n%s", row, out.String())
	}
}

// Without a running daemon, list says so for Codex and doesn't start it.
func TestCodexListWithoutDaemon(t *testing.T) {
	e := newCodexEnv(t, false, "exit 0\n")
	var out, errout syncBuffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if !strings.Contains(errout.String(), "Codex: the daemon isn't running") {
		t.Fatalf("stderr:\n%s", errout.String())
	}
	if strings.Contains(e.callLog(t), "start") {
		t.Fatal("list started the daemon")
	}
}

// Without codex on PATH, list says nothing about Codex.
func TestCodexListWithoutCodex(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	liveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	t.Setenv(piHomeEnv, filepath.Join(t.TempDir(), "pi-home"))
	t.Setenv("PATH", filepath.Dir(fakeEntire(t))+string(os.PathListSeparator)+"/usr/bin:/bin")
	var out, errout syncBuffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if strings.Contains(errout.String(), "Codex") {
		t.Fatalf("stderr mentions Codex:\n%s", errout.String())
	}
}

// Without a daemon, attach says how to get a session onto one.
func TestCodexAttachWithoutDaemon(t *testing.T) {
	e := newCodexEnv(t, false, "exit 0\n")
	err := Run(t.Context(), []string{attachCmd, "codex:" + threadID}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if !errors.Is(err, codex.ErrDaemonNotRunning) || !strings.Contains(err.Error(), "start a session with 'entire stream codex'") {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(e.callLog(t), "start") {
		t.Fatal("attach started the daemon")
	}
}

// fileHome makes an agent's home a regular file: listing it fails.
func fileHome(t *testing.T, env string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "home")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(env, path)
}

// One agent failing: reported, the others listed, and no "no sessions".
func TestListOneAgentFails(t *testing.T) {
	newCodexEnv(t, false, "exit 0\n") // Codex skipped: no daemon
	fileHome(t, claudeHomeEnv)
	var out, errout syncBuffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if !strings.Contains(errout.String(), "cannot list Claude sessions") || strings.Contains(out.String(), "no Claude, Pi or Codex sessions") {
		t.Fatalf("out:\n%s\nerr:\n%s", out.String(), errout.String())
	}
}

// Every agent that ran failing is an error, whether Codex was skipped or not.
func TestListEveryAgentThatRanFails(t *testing.T) {
	newCodexEnv(t, false, "exit 0\n") // Codex skipped: no daemon
	fileHome(t, claudeHomeEnv)
	fileHome(t, piHomeEnv)
	err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if err == nil || !strings.Contains(err.Error(), "cannot list the checkout's sessions") {
		t.Fatalf("err = %v", err)
	}
}

// The stream state is per session: Codex streams beside another observer's
// session; a resumed Codex session another observer streams is refused
// before codex starts (as is attaching it), and a new one whose thread
// turns out to be held fails to start its stream, which the status says.
func TestCodexBesideAnotherObserver(t *testing.T) {
	e := newCodexEnv(t, true, openTUI(true))
	e.thread(t, e.repo)
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(e.repo, streamsDir)})
	defer held.Close()
	if err := held.Claim("66666666-6666-4666-8666-666666666666"); err != nil {
		t.Fatal(err)
	}
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("beside a held session: %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())

	if err := held.Claim(threadID); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(e.args); err != nil {
		t.Fatal(err)
	}
	err := Run(t.Context(), []string{codexCmd, "--", codexResume, threadID}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if !errors.Is(err, livestream.ErrSessionLocked) || !strings.Contains(err.Error(), "streams session "+threadID) {
		t.Fatalf("resuming a held session: err = %v, want the lock error", err)
	}
	if got := e.codexArgs(t); got != nil {
		t.Errorf("codex ran with %q", got)
	}
	e.d.SetLoaded(threadID)
	err = Run(t.Context(), []string{attachCmd, "codex:" + threadID}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if !errors.Is(err, livestream.ErrSessionLocked) {
		t.Fatalf("attaching a held session: err = %v, want the lock error", err)
	}

	// A new session: its thread is found, then its stream can't start.
	e.d.SetLoaded()
	e.d.OnRequest("thread/resume", func(json.RawMessage) []codextest.Notification {
		_ = os.WriteFile(e.marker, nil, 0o600) //nolint:errcheck // the TUI times out without it
		return nil
	})
	if err := os.Remove(e.marker); err != nil {
		t.Fatal(err)
	}
	term = syncBuffer{}
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("a new session: %v\n%s", err, term.String())
	}
	if !strings.Contains(term.String(), "cannot start the stream of Codex session "+threadID) {
		t.Errorf("status does not say the held session's stream could not start:\n%s", term.String())
	}
}
