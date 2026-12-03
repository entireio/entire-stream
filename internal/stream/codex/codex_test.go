package codex

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/entireio/cli/redact"
	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const (
	codexCmd = "codex"
	// Secrets the CLI's built-in redaction rules find, split so this file
	// holds none.
	fakeAWSKey   = "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	fakeDBSecret = "Tr0ub4dor" + "-x9q"
	fakeDBURL    = "postgres://stream:" + fakeDBSecret + "@db.internal:5432/app"
	keyText      = `"text":"hi"`
	otherID      = "01a17007-99aa-7952-9f6d-f9d9cd82e9d1"
	earlierID    = "01a17007-99aa-7952-9f6d-f9d9cd82e9d2"
	// codexTUIMeta is how the 0.166 terminal TUI saves a session (on
	// Codex's daemon): source vscode, originator codex-tui.
	codexTUIMeta = `"originator":"codex-tui","source":"vscode"`
	codexSubOK   = "sub"
)

// sleepEnv makes this test binary a codex that sleeps (codexLink).
const sleepEnv = "ENTIRE_STREAM_TEST_CODEX_SLEEP"

// mainEnv makes this test binary, run as `<binary> codex args...`, run
// `entire stream codex args...` (Run): the command Codex runs, and the
// background run StreamOwn starts.
const mainEnv = "ENTIRE_STREAM_TEST_CODEX_MAIN"

// TestMain hides an installed codex: no test may run the real Codex. Whole PATH directories holding a codex are dropped (with
// whatever else they hold); tests that need codex put a fake first on PATH.
// The tools the tests run must still be found.
func TestMain(m *testing.M) {
	if os.Getenv(sleepEnv) != "" { // codexLink's codex
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}
	if os.Getenv(mainEnv) == "1" && len(os.Args) > 1 && os.Args[1] == codexCmd { // `entire stream codex`
		if err := Run(context.Background(), os.Args[2:], os.Stdin, os.Stdout, os.Stderr); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	var keep []string
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		if _, err := os.Stat(filepath.Join(dir, codexCmd)); err != nil {
			keep = append(keep, dir)
		}
	}
	if err := os.Setenv("PATH", strings.Join(keep, string(os.PathListSeparator))); err != nil {
		panic(err)
	}
	tools := []string{"git"}
	if runtime.GOOS != "windows" { // there the fakes, shell scripts, skip their tests
		tools = append(tools, "curl", "sh")
	}
	for _, tool := range tools {
		if _, err := exec.LookPath(tool); err != nil {
			fmt.Fprintf(os.Stderr, "codex tests: %s is not on PATH once the folders holding codex are dropped: %v\n", tool, err)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

// run is entire stream's codex, as the root command routes it: args as entire stream gets them.
func run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	switch args[0] {
	case codexCmd:
		return Run(ctx, args[1:], in, out, errout)
	}
	panic("run: " + args[0])
}

// codexEnv is a checkout, a fake ingest, an empty CODEX_HOME and a fake
// codex on PATH that saves its session as Codex does: a new session's
// rollout, rollout-<time>-<id>.jsonl in today's day folder of
// $CODEX_HOME/sessions, written at the first prompt (session_meta with
// codex's folder as cwd, then each item as it completes); a resumed one's
// new turn appended to its rollout. It records its arguments and its
// folder, then runs the test's script.
type codexEnv struct {
	repo, home string
	in         *streamtest.Ingest
	args, cwd  string // the fake codex's arguments, one per line, and its folder ($(pwd -P) | $FAKE_ENV | $CODEX_HOME)
	base       string
	id         string // the session the fake codex starts or resumes (FAKE_ID for a new one)
}

// freshCodexID is a UUIDv7 session ID made now, as Codex makes a new
// session's (one made before the launch isn't the launched codex's), set
// apart by n.
func freshCodexID(n int) string {
	ms := time.Now().UnixMilli()
	return fmt.Sprintf("%08x-%04x-7000-8000-%012x", ms>>16, ms&0xffff, n)
}

// newCodexEnv sets up codexEnv. body is the fake codex's script after its
// setup, which sets ID (the resumed session's or, for a new one,
// $FAKE_ID, e.id: fresh), FILE (its rollout), DIR (its folder), and
// defines start (create the new session's rollout with its session_meta),
// meta <id> (a session_meta line for <id> in DIR) and add <file> (append a
// turn file of the test's to the rollout, a line at a time).
func newCodexEnv(t *testing.T, body string) *codexEnv {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	base := t.TempDir()
	e := &codexEnv{repo: repo, in: in, base: base, home: filepath.Join(base, "codex-home"),
		args: filepath.Join(base, "args"), cwd: filepath.Join(base, "cwd"), id: freshCodexID(1)}
	t.Setenv("FAKE_ID", e.id)
	fake := streamtest.Script(t, codexCmd, `printf '%s\n' "$@" > '`+e.args+`'
DIR=$(pwd -P)
echo "$DIR | $FAKE_ENV | $CODEX_HOME" > '`+e.cwd+`'
ID=
prev=
for a in "$@"; do
	[ "$prev" = resume ] && case "$a" in -*) ;; *) ID=$a;; esac
	prev=$a
done
SESSIONS="$CODEX_HOME/sessions"
meta() { printf '{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":"%s","cwd":"%s",`+codexTUIMeta+`}}\n' "$1" "$DIR"; }
if [ -n "$ID" ]; then
	FILE=$(ls "$SESSIONS"/*/*/*/rollout-*-"$ID".jsonl | head -n 1)
else
	ID=$FAKE_ID
	FILE="$SESSIONS/$(date +%Y/%m/%d)/rollout-$(date +%Y-%m-%dT%H-%M-%S)-$ID.jsonl"
fi
start() { mkdir -p "$(dirname "$FILE")" && meta "$ID" > "$FILE"; }
add() { while IFS= read -r line; do printf '%s\n' "$line" >> "$FILE"; sleep 0.05; done < "$1"; }
`+body)
	streamtest.LiveEnv(t, repo, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(streamtest.PiHomeEnv, filepath.Join(base, "pi-home"))
	t.Setenv(codexHomeEnv, e.home)
	return e
}

const threadID = "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"

// turnFile writes a turn for the fake codex to add, its prompt text and
// item IDs (u<n>, m<n>, turn t<n>) set apart by n, and returns its path.
func (e *codexEnv) turnFile(t *testing.T, n int, prompt string) string {
	t.Helper()
	turn := strings.NewReplacer(`"t1"`, fmt.Sprintf(`"t%d"`, n), `"u1"`, fmt.Sprintf(`"u%d"`, n), `"m1"`, fmt.Sprintf(`"m%d"`, n), keyText, `"text":`+strconv.Quote(prompt)).Replace(rolloutTurn)
	path := filepath.Join(e.base, fmt.Sprintf("turn%d.jsonl", n))
	if err := os.WriteFile(path, []byte(turn), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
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

func (e *codexEnv) ranIn(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(e.cwd)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(string(data), "\n")
}

// assertClosed checks the session (e.id) was streamed and closed.
func (e *codexEnv) assertClosed(t *testing.T, term string) {
	t.Helper()
	got := e.in.Stored(e.id)
	if len(got) < 3 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose || !slices.Contains(got, "records") {
		t.Fatalf("stored %v, want the session opened, records and closed\n%s", got, term)
	}
}

// A new session: codex runs as plain codex, in the launch folder with the
// user's environment and its arguments unchanged; its rollout, once saved
// at the first prompt, is found (not the folder's earlier session's),
// streamed as Codex writes it, and closed when codex exits.
func TestCodexStreamsANewSession(t *testing.T) {
	t.Setenv("FAKE_ENV", "the user's")
	e := newCodexEnv(t, `sleep 0.3
start
add "$TURN"
sleep 0.3
exit 0
`)
	writeRolloutFile(t, e.home, "rollout-2030-01-02T03-04-05-"+earlierID+".jsonl", metaPayload(earlierID, e.repo, "")+rolloutTurn)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd, "--", "-m", "o3", "-c", "a=1"}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := e.codexArgs(t), []string{"-m", "o3", "-c", "a=1"}; !slices.Equal(got, want) {
		t.Fatalf("codex ran with %q, want %q", got, want)
	}
	if got := e.ranIn(t); got != e.repo+" | the user's | "+e.home {
		t.Fatalf("codex ran in %q", got)
	}
	e.assertClosed(t, term.String())
	if got := e.in.Stored(earlierID); len(got) != 0 {
		t.Fatalf("streamed the folder's earlier session: %v", got)
	}
	if !strings.Contains(streamtest.StatusLogs(t, e.repo), "session "+e.id+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", streamtest.StatusLogs(t, e.repo))
	}
	logPath := streamtest.CheckRunLog(t, e.repo, term.String(), codexBinName, e.id, agentrun.Version())
	if data, err := os.ReadFile(logPath); err != nil || !strings.Contains(string(data), "Streaming Codex session "+e.id) {
		t.Fatalf("status log = %q, %v; want the session", data, err)
	}
}

// A second session codex starts in the folder (its /new) is not streamed
// (the first is), and the summary says so, not only the run's log; two new
// sessions saved together are both refused.
func TestCodexAnotherSessionInTheFolder(t *testing.T) {
	e := newCodexEnv(t, `start
add "$TURN"
sleep 0.5
OTHER="$(dirname "$FILE")/rollout-2030-01-02T03-04-06-$OTHER_ID.jsonl"
meta "$OTHER_ID" > "$OTHER"
cat "$TURN" >> "$OTHER"
sleep 1.5
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	other := freshCodexID(2)
	t.Setenv("OTHER_ID", other)
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())
	if got := e.in.Stored(other); len(got) != 0 {
		t.Fatalf("streamed the second session: %v", got)
	}
	// Status goes to the session's log: this is the terminal's problems.
	if !strings.Contains(term.String(), agent.NotStreaming+" "+other) {
		t.Fatalf("the summary does not report the second session:\n%s", term.String())
	}

	// Saved together: neither.
	e2 := newCodexEnv(t, `start
OTHER="$(dirname "$FILE")/rollout-2030-01-02T03-04-06-$OTHER_ID.jsonl"
meta "$OTHER_ID" > "$OTHER"
cat "$TURN" >> "$OTHER"
cat "$TURN" >> "$FILE"
sleep 1
exit 0
`)
	t.Setenv("TURN", e2.turnFile(t, 1, "hi"))
	t.Setenv("OTHER_ID", freshCodexID(2))
	term = streamtest.SyncBuffer{}
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if ids := e2.in.IDs(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
	if !strings.Contains(term.String(), "another codex runs in this folder, so neither is streamed") {
		t.Fatalf("the summary does not report the refusal:\n%s", term.String())
	}
}

// A Codex session's secrets are redacted as Claude's are (sessionsource
// redacts every agent's lines): no request carries them.
func TestCodexSecretsNeverReachTheServer(t *testing.T) {
	e := newCodexEnv(t, `start
add "$TURN"
sleep 0.3
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "deploy with "+fakeAWSKey+" to "+fakeDBURL))
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())
	assertRedacted(t, e.in)
}

// assertRedacted checks that no request in carries the fake secrets, and
// some carry the placeholder.
func assertRedacted(t *testing.T, in *streamtest.Ingest) {
	t.Helper()
	sent := bytes.Join(in.Received(), []byte("\n"))
	for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
		if bytes.Contains(sent, []byte(secret)) {
			t.Errorf("a request carried the secret %q", secret)
		}
	}
	if !bytes.Contains(sent, []byte(redact.RedactedPlaceholder)) {
		t.Errorf("no request carries the placeholder:\n%s", sent)
	}
}

// resume <uuid> and resume --last (the folder's newest session, as resume
// <uuid>): codex runs in the session's folder with its arguments
// otherwise unchanged; the session streams, its history then the new
// turn, and is closed when codex exits.
func TestCodexResume(t *testing.T) {
	for name, last := range map[string]bool{"resume <id>": false, "resume --last": true} {
		t.Run(name, func(t *testing.T) {
			e := newCodexEnv(t, `add "$TURN"
sleep 0.3
exit 0
`)
			sub := filepath.Join(e.repo, codexSubOK)
			if err := os.Mkdir(sub, 0o700); err != nil {
				t.Fatal(err)
			}
			e.id = threadID
			writeRolloutFile(t, e.home, "rollout-2030-01-02T03-04-05-"+threadID+".jsonl", metaPayload(threadID, sub, "")+rolloutTurn)
			t.Setenv("TURN", e.turnFile(t, 2, "go on"))
			args := []string{codexCmd, "--", "-m", "o3", codexResume, threadID}
			if last {
				args[len(args)-1] = codexLastOption
				t.Chdir(sub)
			}
			var term streamtest.SyncBuffer
			if err := run(t.Context(), args, strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got, want := e.codexArgs(t), []string{"-m", "o3", codexResume, threadID}; !slices.Equal(got, want) {
				t.Fatalf("codex ran with %q, want %q", got, want)
			}
			if got := e.ranIn(t); !strings.HasPrefix(got, sub+" |") {
				t.Fatalf("codex ran in %q, want %s", got, sub)
			}
			e.assertClosed(t, term.String())
			log := streamtest.StatusLogs(t, e.repo)
			if !last && !strings.Contains(log, "resuming Codex session "+threadID+" in sub, where it ran") {
				t.Errorf("no resume status line:\n%s", log)
			}
			if last && !strings.Contains(log, "resume --last: Codex session "+threadID+" (in sub, last changed ") {
				t.Errorf("no line naming the session --last resolved to:\n%s", log)
			}
			bodies := bytes.Join(e.in.Received(), nil)
			if !bytes.Contains(bodies, []byte("go on")) || !bytes.Contains(bodies, []byte("Hello.")) {
				t.Fatalf("the history and the new turn weren't both streamed:\n%s", bodies)
			}
		})
	}
}

// Refusals come before codex runs.
func TestCodexRefusals(t *testing.T) {
	e := newCodexEnv(t, "exit 0\n")
	for _, args := range [][]string{{codexExecCmd, "hi"}, {codexRemoteOption, "ws://h:1"}, {codexResume}, {codexResume, codexLastOption}, {codexResume, otherID}, {"-C", "/d"}} {
		err := run(t.Context(), append([]string{codexCmd, "--"}, args...), strings.NewReader(""), &streamtest.SyncBuffer{}, &streamtest.SyncBuffer{})
		if err == nil {
			t.Errorf("%q: not refused", args)
		}
	}
	if got := e.codexArgs(t); got != nil {
		t.Fatalf("codex ran with %q", got)
	}
}

// Codex's exit code is the command's; exiting before any prompt, it saved
// no session: nothing streamed, no problem, so the terminal hears nothing.
func TestCodexExitCode(t *testing.T) {
	newCodexEnv(t, "exit 4\n")
	var term streamtest.SyncBuffer
	err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term)
	var exit *agentrun.ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != codexCmd {
		t.Fatalf("err = %v, want codex's exit code 4\n%s", err, term.String())
	}
	if term.String() != "" {
		t.Errorf("the terminal got %q, want nothing", term.String())
	}
}

// The stream state is per session: Codex streams beside another observer's
// session; a resumed Codex session another observer streams is refused
// before codex starts, and a new one whose session
// turns out to be held fails to start its stream, which the status says.
func TestCodexBesideAnotherObserver(t *testing.T) {
	e := newCodexEnv(t, `[ -f "$FILE" ] || start
add "$TURN"
sleep 0.3
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(e.repo, agentrun.StreamsDir)})
	defer held.Close()
	if err := held.Claim("66666666-6666-4666-8666-666666666666"); err != nil {
		t.Fatal(err)
	}
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("beside a held session: %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())

	if err := held.Claim(e.id); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(e.args); err != nil {
		t.Fatal(err)
	}
	err := run(t.Context(), []string{codexCmd, "--", codexResume, e.id}, strings.NewReader(""), &streamtest.SyncBuffer{}, &streamtest.SyncBuffer{})
	if !errors.Is(err, livestream.ErrSessionLocked) || !strings.Contains(err.Error(), "session "+e.id+" is already being streamed") {
		t.Fatalf("resuming a held session: err = %v, want the lock error", err)
	}
	if got := e.codexArgs(t); got != nil {
		t.Errorf("codex ran with %q", got)
	}

	// A new session: its rollout is found, then its stream can't start,
	// and the held session's log is left alone.
	heldID := freshCodexID(5)
	if err := held.Claim(heldID); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAKE_ID", heldID)
	if err := os.RemoveAll(filepath.Join(e.home, "sessions")); err != nil {
		t.Fatal(err)
	}
	term = streamtest.SyncBuffer{}
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("a new session: %v\n%s", err, term.String())
	}
	if !strings.Contains(term.String(), "cannot start its stream") {
		t.Errorf("status does not say the held session's stream could not start:\n%s", term.String())
	}
	if _, err := os.Lstat(filepath.Join(e.repo, ".entire", "tmp", "codex", heldID+".redacted.jsonl")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the held session's log was written: %v", err)
	}
}

// A session another codex saves in the launch folder after the session is
// chosen and before codex is launched (here when the stream asks entire
// for a token) isn't taken for this codex's: the folders' files are noted
// again just before launch.
func TestCodexSkipsASessionSavedBeforeLaunch(t *testing.T) {
	e := newCodexEnv(t, `start
add "$TURN"
sleep 0.3
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	foreign := freshCodexID(7)
	day := time.Now().Format("2006/01/02")
	folder := filepath.Join(e.home, "sessions", filepath.FromSlash(day))
	file := filepath.Join(folder, "rollout-2030-01-02T03-04-05-"+foreign+".jsonl")
	entire := streamtest.Script(t, "entire", `mkdir -p '`+folder+`'
[ -f '`+file+`' ] || printf '%s' '`+strings.Replace(metaPayload(foreign, e.repo, codexTUIMeta), "\n", "", 1)+`' > '`+file+`' && echo >> '`+file+`'
for a in "$@"; do [ "$a" = token ] && { echo tok-SECRET-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2
`)
	t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("the fake entire wrote no session: %v", err)
	}
	if ids := e.in.IDs(); !slices.Equal(ids, []string{e.id}) {
		t.Fatalf("streamed sessions %q, want only %s\n%s", ids, e.id, term.String())
	}
}

// A relative CODEX_HOME is resolved against the folder entire stream runs
// in, and codex gets it so, absolute: codex may run in another folder (a
// resumed session runs where it ran).
func TestCodexGetsAnAbsoluteHome(t *testing.T) {
	e := newCodexEnv(t, "exit 0\n")
	t.Setenv(codexHomeEnv, "rel-home")
	if err := run(t.Context(), []string{codexCmd}, strings.NewReader(""), &streamtest.SyncBuffer{}, &streamtest.SyncBuffer{}); err != nil {
		t.Fatal(err)
	}
	if got := e.ranIn(t); !strings.HasSuffix(got, " | "+filepath.Join(e.repo, "rel-home")) {
		t.Fatalf("codex ran as %q, want CODEX_HOME %s", got, filepath.Join(e.repo, "rel-home"))
	}
}

// rolloutTurn is a hand-written item-path rollout's first turn, after its
// session_meta line.
const rolloutTurn = `{"timestamp":"2030-01-02T03:04:06.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}
{"timestamp":"2030-01-02T03:04:06.000Z","type":"turn_context","payload":{"turn_id":"t1","model":"gpt-test"}}
{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"hi"}]}}}
{"timestamp":"2030-01-02T03:04:08.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"AgentMessage","id":"m1","content":[{"type":"Text","text":"Hello."}]}}}
{"timestamp":"2030-01-02T03:04:09.000Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":100,"cached_input_tokens":60,"output_tokens":10}}}}
{"timestamp":"2030-01-02T03:04:10.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}
`

// metaPayload is a rollout's session_meta line for session id run in cwd,
// with extra payload fields (JSON) or else a plain "cli" source.
func metaPayload(id, cwd, extra string) string {
	if extra == "" {
		extra = `"source":"cli"`
	}
	return fmt.Sprintf(`{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":%q,"cwd":%q,%s}}`, id, cwd, extra) + "\n"
}

// writeRollout writes content as session id's rollout in Codex home home.
func writeRollout(t *testing.T, home, id, content string) {
	t.Helper()
	writeRolloutFile(t, home, "rollout-2030-01-02T03-04-05-"+id+".jsonl", content)
}

func writeRolloutFile(t *testing.T, home, name, content string) {
	t.Helper()
	dir := filepath.Join(home, "sessions", "2030", "01", "02")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A resumed session's continuation that ran outside the checkout is left
// out, and the terminal's summary says so even though the session's stream
// started: Codex's refusals concern other files than the one streaming.
func TestCodexLeftOutContinuationInSummary(t *testing.T) {
	e := newCodexEnv(t, `add "$TURN"
sleep 0.3
exit 0
`)
	e.id = threadID
	writeRolloutFile(t, e.home, "rollout-2030-01-02T03-04-05-"+threadID+".jsonl", metaPayload(threadID, e.repo, "")+rolloutTurn)
	const window = "01a17007-99aa-7952-9f6d-f9d9cd82e9e0"
	writeRolloutFile(t, e.home, "rollout-2030-01-03T09-00-00-"+threadID+"_"+window+".jsonl", metaPayload(window, "/elsewhere/outside", "")+rolloutTurn)
	t.Setenv("TURN", e.turnFile(t, 2, "go on"))
	var term streamtest.SyncBuffer
	if err := run(t.Context(), []string{codexCmd, "--", codexResume, threadID}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("run: %v\n%s", err, term.String())
	}
	if log := streamtest.StatusLogs(t, e.repo); !strings.Contains(log, "is left out") {
		t.Fatalf("the log lacks the refusal:\n%s", log)
	}
	if !strings.Contains(term.String(), "is left out") {
		t.Fatalf("the terminal's summary lacks the left-out continuation:\n%s", term.String())
	}
}
