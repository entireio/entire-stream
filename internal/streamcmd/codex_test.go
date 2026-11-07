package streamcmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/cli/redact"
	"github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	codexCmd  = "codex"
	attachCmd = "attach"
	keyText   = `"text":"hi"`
	otherID   = "01a17007-99aa-7952-9f6d-f9d9cd82e9d1"
	earlierID = "01a17007-99aa-7952-9f6d-f9d9cd82e9d2"
	// codexTUIMeta is how the 0.166 terminal TUI saves a session (on
	// Codex's daemon): source vscode, originator codex-tui.
	codexTUIMeta = `"originator":"codex-tui","source":"vscode"`
	codexSubOK   = "sub"
)

// TestMain hides an installed codex: no test may run the real Codex. Whole PATH directories holding a codex are dropped (with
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

// codexEnv is a checkout, a fake ingest, an empty CODEX_HOME and a fake
// codex on PATH that saves its session as Codex does: a new session's
// rollout, rollout-<time>-<id>.jsonl in today's day folder of
// $CODEX_HOME/sessions, written at the first prompt (session_meta with
// codex's folder as cwd, then each item as it completes); a resumed one's
// new turn appended to its rollout. It records its arguments and its
// folder, then runs the test's script.
type codexEnv struct {
	repo, home string
	in         *ingest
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
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	base := t.TempDir()
	e := &codexEnv{repo: repo, in: in, base: base, home: filepath.Join(base, "codex-home"),
		args: filepath.Join(base, "args"), cwd: filepath.Join(base, "cwd"), id: freshCodexID(1)}
	t.Setenv(codexHomeEnv, e.home)
	t.Setenv("FAKE_ID", e.id)
	fake := script(t, codexCmd, `printf '%s\n' "$@" > '`+e.args+`'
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
	liveEnv(t, repo, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(piHomeEnv, filepath.Join(base, "pi-home"))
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
	got := e.in.stored(e.id)
	if len(got) < 3 || got[0] != kindOpen || got[len(got)-1] != kindClose || !slices.Contains(got, "records") {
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
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd, "--", "-m", "o3", "-c", "a=1"}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := e.codexArgs(t), []string{"-m", "o3", "-c", "a=1"}; !slices.Equal(got, want) {
		t.Fatalf("codex ran with %q, want %q", got, want)
	}
	if got := e.ranIn(t); got != e.repo+" | the user's | "+e.home {
		t.Fatalf("codex ran in %q", got)
	}
	e.assertClosed(t, term.String())
	if got := e.in.stored(earlierID); len(got) != 0 {
		t.Fatalf("streamed the folder's earlier session: %v", got)
	}
	if !strings.Contains(statusLogs(t, e.repo), "session "+e.id+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", statusLogs(t, e.repo))
	}
	logPath := checkRunLog(t, e.repo, term.String(), codexBinName, e.id)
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
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())
	if got := e.in.stored(other); len(got) != 0 {
		t.Fatalf("streamed the second session: %v", got)
	}
	// Status goes to the session's log: this is the terminal's problems.
	if !strings.Contains(term.String(), codex.NotStreaming+" "+other) {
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
	term = syncBuffer{}
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if ids := e2.in.ids(); len(ids) != 0 {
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
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	e.assertClosed(t, term.String())
	assertRedacted(t, e.in)
}

// assertRedacted checks that no request in carries the fake secrets, and
// some carry the placeholder.
func assertRedacted(t *testing.T, in *ingest) {
	t.Helper()
	sent := bytes.Join(in.received(), []byte("\n"))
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
			var term syncBuffer
			if err := Run(t.Context(), args, strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got, want := e.codexArgs(t), []string{"-m", "o3", codexResume, threadID}; !slices.Equal(got, want) {
				t.Fatalf("codex ran with %q, want %q", got, want)
			}
			if got := e.ranIn(t); !strings.HasPrefix(got, sub+" |") {
				t.Fatalf("codex ran in %q, want %s", got, sub)
			}
			e.assertClosed(t, term.String())
			log := statusLogs(t, e.repo)
			if !last && !strings.Contains(log, "resuming Codex session "+threadID+" in sub, where it ran") {
				t.Errorf("no resume status line:\n%s", log)
			}
			if last && !strings.Contains(log, "resume --last: Codex session "+threadID+" (in sub, last changed ") {
				t.Errorf("no line naming the session --last resolved to:\n%s", log)
			}
			bodies := bytes.Join(e.in.received(), nil)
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
		err := Run(t.Context(), append([]string{codexCmd, "--"}, args...), strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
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
	var term syncBuffer
	err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term)
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != codexCmd {
		t.Fatalf("err = %v, want codex's exit code 4\n%s", err, term.String())
	}
	if term.String() != "" {
		t.Errorf("the terminal got %q, want nothing", term.String())
	}
}

// attachRun runs `entire stream attach codex:<id>` in the background until
// stop; done gets its result.
type attachRun struct {
	term   syncBuffer
	cancel context.CancelFunc
	done   chan error
}

func startAttach(t *testing.T, id string) *attachRun {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	r := &attachRun{cancel: cancel, done: make(chan error, 1)}
	go func() {
		r.done <- Run(ctx, []string{attachCmd, "codex:" + id}, strings.NewReader(""), &r.term, &r.term)
	}()
	t.Cleanup(cancel)
	return r
}

// stop is Ctrl-C: the attach returns without error.
func (r *attachRun) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		if err != nil {
			t.Fatalf("attach: %v\n%s", err, r.term.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("attach did not stop\n%s", r.term.String())
	}
}

// attach codex:<id> follows a plain session's saved rollout until Ctrl-C,
// with no codex on PATH, leaving the stream open. It
// takes the ID in any case (Codex's are lower case) and streams the session
// under its own; a folder that isn't printable shows quoted.
func TestCodexAttach(t *testing.T) {
	e := newRolloutEnv(t)
	cwd := filepath.Join(e.repo, "a\tb")
	if err := os.Mkdir(cwd, 0o700); err != nil {
		t.Fatal(err)
	}
	e.rollout(t, threadID, metaPayload(threadID, cwd, "")+rolloutTurn)
	r := startAttach(t, strings.ToUpper(threadID))
	waitFor(t, "the records", func() bool { return slices.Contains(e.in.stored(threadID), "records") })
	r.stop(t)
	if got := e.in.stored(threadID); slices.Contains(got, kindClose) {
		t.Fatalf("attach closed the stream: %v", got)
	}
	log := statusLogs(t, e.repo)
	if !strings.Contains(log, "attached to Codex session "+threadID) {
		t.Errorf("attach does not say which session it attached:\n%s", log)
	}
	if !strings.Contains(log, strconv.Quote(cwd)) || strings.Contains(log, "a\tb") {
		t.Errorf("the folder is not quoted:\n%q", log)
	}
}

// An attached rollout's secrets are redacted:
// no request carries them.
func TestCodexAttachRedactsTheRollout(t *testing.T) {
	e := newRolloutEnv(t)
	secret := strings.Replace(rolloutTurn, `"text":"hi"`, `"text":"deploy with `+fakeAWSKey+` to `+fakeDBURL+`"`, 1)
	e.rollout(t, threadID, metaPayload(threadID, e.repo, "")+secret)
	r := startAttach(t, threadID)
	waitFor(t, "the records", func() bool { return slices.Contains(e.in.stored(threadID), "records") })
	r.stop(t)
	assertRedacted(t, e.in)
}

// A session attached as one file streams from Codex's file itself; when
// Codex saves a resumed turn to a continuation, the stream carries on
// from the session's redacted log on the same stream: every event once,
// in order, the events a stream of the whole chain from its start has. No
// secret reaches a request or the checkout.
func TestCodexAttachSwitchesToTheLog(t *testing.T) {
	e := newRolloutEnv(t)
	e.rollout(t, threadID, metaPayload(threadID, e.repo, "")+strings.Replace(rolloutTurn, keyText, `"text":"deploy with `+fakeAWSKey+`"`, 1))
	r := startAttach(t, threadID)
	waitFor(t, "the first file streamed", func() bool { return bytes.Contains(threadBodies(e.in), []byte("Hello.")) })
	const window = "01a17007-99aa-7952-9f6d-f9d9cd82e9e0"
	resumed := metaPayload(window, e.repo, "") + `{"timestamp":"2030-01-03T09:00:00.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t2"}}
{"timestamp":"2030-01-03T09:00:01.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t2","item":{"type":"UserMessage","id":"u2","content":[{"type":"text","text":"psql ` + fakeDBURL + `"}]}}}
{"timestamp":"2030-01-03T09:00:02.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t2","item":{"type":"AgentMessage","id":"m2","content":[{"type":"Text","text":"Again."}]}}}
{"timestamp":"2030-01-03T09:00:03.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t2"}}
`
	e.rolloutFile(t, "rollout-2030-01-03T09-00-00-"+threadID+"_"+window+".jsonl", resumed)
	waitFor(t, "the continuation streamed", func() bool { return bytes.Contains(threadBodies(e.in), []byte("Again.")) })
	r.stop(t)
	switched, kinds := threadBodies(e.in), e.in.stored(threadID)
	if ids := e.in.streamIDs(threadID); len(ids) != 1 {
		t.Fatalf("the switch to the log started a new stream: streams %q", ids)
	}
	if !strings.Contains(statusLogs(t, e.repo), "following its continuation") {
		t.Errorf("the status log doesn't say the continuation is followed")
	}
	assertRedacted(t, e.in)
	err := filepath.WalkDir(filepath.Join(e.repo, ".entire"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
			if bytes.Contains(data, []byte(secret)) {
				t.Errorf("%s holds the secret %q", path, secret)
			}
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	// The same chain streamed from its start, on a new stream: the same
	// events.
	if err := os.RemoveAll(filepath.Join(e.repo, filepath.FromSlash(streamsDir))); err != nil {
		t.Fatal(err)
	}
	r = startAttach(t, threadID)
	waitFor(t, "a new stream of the whole chain", func() bool {
		return len(e.in.streamIDs(threadID)) == 2 && len(e.in.stored(threadID)) >= len(kinds)
	})
	r.stop(t)
	if got := e.in.stored(threadID); !slices.Equal(got, kinds) {
		t.Fatalf("event kinds: switched %q, from the start %q", kinds, got)
	}
	if got := threadBodies(e.in); !bytes.Equal(got, switched) {
		t.Fatalf("events differ\nswitched        %s\nfrom the start  %s", switched, got)
	}
}

// threadBodies returns threadID's stored event bodies, one per line.
func threadBodies(in *ingest) []byte {
	in.mu.Lock()
	defer in.mu.Unlock()
	var b [][]byte
	for _, body := range in.bodies[threadID] {
		b = append(b, body)
	}
	return bytes.Join(b, []byte("\n"))
}

func TestCodexAttachRefusals(t *testing.T) {
	e := newRolloutEnv(t)
	const (
		zst      = "01a17007-0000-7000-8000-0000000000c1"
		subagent = "01a17007-0000-7000-8000-0000000000c2"
		outside  = "01a17007-0000-7000-8000-0000000000c3"
		unknown  = "01a17007-0000-7000-8000-0000000000c4"
	)
	e.rolloutFile(t, "rollout-2030-01-02T03-04-05-"+zst+".jsonl.zst", "zstd")
	e.rollout(t, subagent, metaPayload(subagent, e.repo, `"source":{"subagent":{"thread_spawn":{"parent_thread_id":"`+threadID+`","depth":1}}}`)+rolloutTurn)
	e.rollout(t, outside, metaPayload(outside, t.TempDir(), "")+rolloutTurn)
	for _, c := range []struct {
		id   string
		want error
		says string
	}{
		{unknown, codex.ErrUnknownSession, "not saved yet"},
		{zst, codex.ErrCompressed, "resume it in Codex to follow it"},
		{subagent, codex.ErrSubagent, ""},
		{outside, codex.ErrOutsideCheckout, ""},
	} {
		err := Run(t.Context(), []string{attachCmd, "codex:" + c.id}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
		if !errors.Is(err, c.want) || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: err = %v, want %v saying %q", c.id, err, c.want, c.says)
		}
	}
	if len(e.in.ids()) != 0 {
		t.Fatal("something was streamed")
	}
}

// list shows the checkout's Codex sessions from their saved files, with no
// codex on PATH: nothing of Codex runs.
func TestCodexList(t *testing.T) {
	e := newRolloutEnv(t)
	e.rollout(t, threadID, metaPayload(threadID, e.repo, "")+rolloutTurn)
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
	newRolloutEnv(t)
	fileHome(t, claudeHomeEnv)
	var out, errout syncBuffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if !strings.Contains(errout.String(), "cannot list Claude sessions") || strings.Contains(out.String(), "no Claude, Pi, Droid, Cursor or Codex sessions") {
		t.Fatalf("out:\n%s\nerr:\n%s", out.String(), errout.String())
	}
}

// Every agent failing is an error.
func TestListEveryAgentFails(t *testing.T) {
	newRolloutEnv(t)
	fileHome(t, codexHomeEnv)
	fileHome(t, claudeHomeEnv)
	fileHome(t, piHomeEnv)
	fileHome(t, droidHomeEnv)
	t.Setenv(cursorDataDirEnv, t.TempDir()) // refused: listing Cursor fails
	err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if err == nil || !strings.Contains(err.Error(), "cannot list the checkout's sessions") {
		t.Fatalf("err = %v", err)
	}
}

// The stream state is per session: Codex streams beside another observer's
// session; a resumed Codex session another observer streams is refused
// before codex starts (as is attaching it), and a new one whose session
// turns out to be held fails to start its stream, which the status says.
func TestCodexBesideAnotherObserver(t *testing.T) {
	e := newCodexEnv(t, `[ -f "$FILE" ] || start
add "$TURN"
sleep 0.3
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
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

	if err := held.Claim(e.id); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(e.args); err != nil {
		t.Fatal(err)
	}
	err := Run(t.Context(), []string{codexCmd, "--", codexResume, e.id}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if !errors.Is(err, livestream.ErrSessionLocked) || !strings.Contains(err.Error(), "session "+e.id+" is already being streamed") {
		t.Fatalf("resuming a held session: err = %v, want the lock error", err)
	}
	if got := e.codexArgs(t); got != nil {
		t.Errorf("codex ran with %q", got)
	}
	err = Run(t.Context(), []string{attachCmd, "codex:" + e.id}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{})
	if !errors.Is(err, livestream.ErrSessionLocked) {
		t.Fatalf("attaching a held session: err = %v, want the lock error", err)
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
	term = syncBuffer{}
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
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
	entire := script(t, "entire", `mkdir -p '`+folder+`'
[ -f '`+file+`' ] || printf '%s' '`+strings.Replace(metaPayload(foreign, e.repo, codexTUIMeta), "\n", "", 1)+`' > '`+file+`' && echo >> '`+file+`'
for a in "$@"; do [ "$a" = token ] && { echo tok-SECRET-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2
`)
	t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("the fake entire wrote no session: %v", err)
	}
	if ids := e.in.ids(); !slices.Equal(ids, []string{e.id}) {
		t.Fatalf("streamed sessions %q, want only %s\n%s", ids, e.id, term.String())
	}
}

// A relative CODEX_HOME is resolved against the folder entire stream runs
// in, and codex gets it so, absolute: codex may run in another folder (a
// resumed session runs where it ran).
func TestCodexGetsAnAbsoluteHome(t *testing.T) {
	e := newCodexEnv(t, "exit 0\n")
	t.Setenv(codexHomeEnv, "rel-home")
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &syncBuffer{}, &syncBuffer{}); err != nil {
		t.Fatal(err)
	}
	if got := e.ranIn(t); !strings.HasSuffix(got, " | "+filepath.Join(e.repo, "rel-home")) {
		t.Fatalf("codex ran as %q, want CODEX_HOME %s", got, filepath.Join(e.repo, "rel-home"))
	}
}

// Another interactive codex running in the launch folder (a real process,
// not this run's): the new session can't be told from its sessions, so
// nothing streams and the summary says why. Codex's own app-server and this
// run's codex don't count.
func TestCodexBesideAnotherCodexInTheFolder(t *testing.T) {
	e := newCodexEnv(t, `start
add "$TURN"
sleep 0.5
exit 0
`)
	t.Setenv("TURN", e.turnFile(t, 1, "hi"))
	link := codexLink(t)
	other := runningCodex(t, link, e.repo)
	// One this process started is this run's own: not another.
	mine := exec.CommandContext(t.Context(), link, "30")
	mine.Dir = e.repo
	if err := mine.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mine.Process.Kill(); _ = mine.Wait() }) //nolint:errcheck // it may have exited
	if pids, err := otherCodex(e.repo); err != nil || !slices.Equal(pids, []int{other}) {
		t.Fatalf("otherCodex = %v, %v; want [%d] (not this process's %d)", pids, err, other, mine.Process.Pid)
	}
	if pids, err := otherCodex(t.TempDir()); err != nil || len(pids) != 0 {
		t.Fatalf("otherCodex of another folder = %v, %v", pids, err)
	}
	var term syncBuffer
	if err := Run(t.Context(), []string{codexCmd}, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if ids := e.in.ids(); len(ids) != 0 {
		t.Fatalf("streamed %v", ids)
	}
	if !strings.Contains(term.String(), codex.NotStreaming+": "+e.id+" appeared in") || !strings.Contains(term.String(), "process "+strconv.Itoa(other)) {
		t.Fatalf("the summary does not say why:\n%s", term.String())
	}
}

// codexLink is a program named codex that sleeps: a link to sleep.
func codexLink(t *testing.T) string {
	t.Helper()
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("no sleep")
	}
	link := filepath.Join(t.TempDir(), codexCmd)
	if err := os.Symlink(sleep, link); err != nil {
		t.Fatal(err)
	}
	return link
}

// runningCodex starts link (codexLink) in dir, detached from this test's
// process tree as another terminal's codex is, and returns its process ID;
// it is killed at cleanup.
func runningCodex(t *testing.T, link, dir string) int {
	t.Helper()
	// The shell exits at once, so the process isn't this test's descendant.
	out, err := exec.CommandContext(t.Context(), "sh", "-c", `cd "$1" || exit 1; "$2" 30 </dev/null >/dev/null 2>&1 & echo $!`, "sh", dir, link).Output()
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) }) //nolint:errcheck // it may have exited
	return pid
}

// codexTUI tells an interactive codex by its arguments.
func TestCodexTUI(t *testing.T) {
	t.Parallel()
	for args, want := range map[string]bool{
		codexCmd:                           true,
		"/opt/bin/codex -m o3 fix it":      true,
		"codex resume 01a17007":            true,
		"codex -- exec":                    true,
		"codex app-server daemon start":    false,
		"/usr/local/bin/codex exec hi":     false,
		"codex -c a=1 mcp-server":          true, // not a known subcommand
		"codex mcp list":                   false,
		"node /usr/local/bin/codex resume": false, // the npm wrapper: its child is the codex
		"codexx":                           false,
	} {
		if got := codexTUI(args); got != want {
			t.Errorf("codexTUI(%q) = %v, want %v", args, got, want)
		}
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

// rolloutEnv is a checkout, a fake ingest and a Codex home ($CODEX_HOME),
// with no codex on PATH.
type rolloutEnv struct {
	repo, home string
	in         *ingest
}

func newRolloutEnv(t *testing.T) *rolloutEnv {
	t.Helper()
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	base := t.TempDir()
	liveEnv(t, repo, "", api, filepath.Join(base, "claude-home"))
	t.Setenv(piHomeEnv, filepath.Join(base, "pi-home"))
	e := &rolloutEnv{repo: repo, home: filepath.Join(base, "codex-home"), in: in}
	t.Setenv(codexHomeEnv, e.home)
	return e
}

func (e *rolloutEnv) rollout(t *testing.T, id, content string) {
	t.Helper()
	writeRollout(t, e.home, id, content)
}

func (e *rolloutEnv) rolloutFile(t *testing.T, name, content string) {
	t.Helper()
	writeRolloutFile(t, e.home, name, content)
}
