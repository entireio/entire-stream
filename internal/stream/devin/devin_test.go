package devin

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const (
	firstTurn = "first-turn.json"
	resumed   = "resumed.json"
	exitZero  = "0"
	cliFolder = "cli" // of Devin CLI's database
)

// TestMain hides an installed devin: no test may run the real one. Whole
// PATH folders holding a devin are dropped; tests put a fake first.
func TestMain(m *testing.M) {
	var keep []string
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		if _, err := os.Stat(filepath.Join(dir, Name)); err != nil {
			keep = append(keep, dir)
		}
	}
	if err := os.Setenv("PATH", strings.Join(keep, string(os.PathListSeparator))); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

type env struct {
	*streamtest.FakeDevin

	t    *testing.T
	repo string // the checkout as git resolves it, the current folder
	in   *streamtest.Ingest
	term streamtest.SyncBuffer
}

func newEnv(t *testing.T) *env {
	t.Helper()
	repo, err := filepath.EvalSymlinks(streamtest.Checkout(t))
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	d := streamtest.NewFakeDevin(t, cliFolder)
	sessions := os.Getenv(sessionsDirEnv)
	streamtest.LiveEnv(t, repo, d.Bin, api, filepath.Join(t.TempDir(), "home"))
	t.Setenv(sessionsDirEnv, sessions)
	return &env{FakeDevin: d, t: t, repo: repo, in: in}
}

// start runs entire stream devin and returns once the fake devin runs; the
// returned function makes that exit with code and waits for the command.
func (e *env) start(args ...string) (quit func(code string) error) {
	e.t.Helper()
	done := make(chan error, 1)
	go func() { done <- Run(e.t.Context(), args, strings.NewReader(""), &e.term, &e.term) }()
	streamtest.WaitFor(e.t, "devin to run", func() bool {
		select {
		case err := <-done:
			e.t.Fatalf("ended before devin ran: %v\n%s", err, e.term.String())
		default:
		}
		return e.Ran()
	})
	return func(code string) error {
		e.Quit(e.t, code)
		return <-done
	}
}

// sent is every event the server stored of session id, as one text.
func (e *env) sent(id string) string {
	return string(bytes.Join(asBytes(e.in.Events(id)), []byte("\n")))
}

func asBytes[T ~[]byte](in []T) (out [][]byte) {
	for _, b := range in {
		out = append(out, b)
	}
	return out
}

func (e *env) waitSent(id, text string) {
	e.t.Helper()
	streamtest.WaitFor(e.t, text+" to be sent", func() bool { return strings.Contains(e.sent(id), text) })
}

func (e *env) refuses(want string, args ...string) {
	e.t.Helper()
	err := Run(e.t.Context(), args, strings.NewReader(""), &e.term, &e.term)
	if err == nil || !strings.Contains(err.Error(), want) {
		e.t.Errorf("%q: %v, want %q", args, err, want)
	}
	if e.Ran() || len(e.in.IDs()) != 0 {
		e.t.Errorf("%q: devin ran, or something was streamed", args)
	}
}

// A new session: devin gets its arguments as given, the session it creates is
// found and streamed as it grows, and devin's exit closes it.
func TestNewSessionStreams(t *testing.T) {
	e := newEnv(t)
	quit := e.start("--", "--model", "m", "--", "go")
	e.Store(t, streamtest.DevinID, e.repo, 5, firstTurn)
	e.waitSent(streamtest.DevinID, "PROBE-DONE-ONE")
	e.Store(t, streamtest.DevinID, e.repo, 6, resumed)
	if err := quit(exitZero); err != nil {
		t.Fatalf("%v\n%s", err, e.term.String())
	}
	if got := e.AgentArgs(t); !slices.Equal(got, []string{"--model", "m", "--", "go"}) {
		t.Errorf("devin ran with %q", got)
	}
	kinds := e.in.Stored(streamtest.DevinID)
	if len(e.in.StreamIDs(streamtest.DevinID)) != 1 || len(kinds) < 3 || kinds[0] != streamtest.KindOpen || kinds[len(kinds)-1] != streamtest.KindClose {
		t.Errorf("stored %v, want one stream, opened and closed\n%s", kinds, streamtest.StatusLogs(t, e.repo))
	}
	sent := e.sent(streamtest.DevinID)
	if !strings.Contains(sent, "PROBE-DONE-TWO") || strings.Contains(sent, "SYSTEM-PROMPT") {
		t.Errorf("the last turn is missing, or Devin's own prompts were sent:\n%s", sent)
	}
	if out := e.term.String(); !strings.Contains(out, "streamed devin:"+streamtest.DevinID) {
		t.Errorf("printed:\n%s", out)
	}
	git := exec.CommandContext(t.Context(), "git", "status", "--porcelain")
	if out, err := git.CombinedOutput(); err != nil || len(out) != 0 {
		t.Errorf("git status: %s %v", out, err)
	}
}

// Resuming, by ID or as the latest, streams that session on, in the folder it
// ran in, on the stream it had.
func TestResumedSessionStreamsOn(t *testing.T) {
	e := newEnv(t)
	sub := filepath.Join(e.repo, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	e.Store(t, "other-one", e.repo, 9, firstTurn)
	e.Store(t, streamtest.DevinID, sub, 5, firstTurn)
	quit := e.start("--", resumeOption, streamtest.DevinID)
	e.waitSent(streamtest.DevinID, "PROBE-DONE-ONE")
	if err := quit("7"); !isExit(err, 7) {
		t.Fatalf("err = %v, want devin's exit code 7\n%s", err, e.term.String())
	}
	if ran, err := os.ReadFile(e.RanIn); err != nil || strings.TrimSpace(string(ran)) != sub {
		t.Errorf("devin ran in %s (%v), want %s", ran, err, sub)
	}

	again := newRun(t, e)
	t.Chdir(sub)
	quit = again.start("--", continueOption, "-p", "go on")
	e.Store(t, streamtest.DevinID, sub, 6, resumed)
	e.waitSent(streamtest.DevinID, "PROBE-DONE-TWO")
	if err := quit(exitZero); err != nil {
		t.Fatalf("%v\n%s", err, again.term.String())
	}
	if got := again.AgentArgs(t); !slices.Equal(got, []string{resumeOption, streamtest.DevinID, "-p", "go on"}) {
		t.Errorf("devin ran with %q", got)
	}
	if n := strings.Count(e.sent(streamtest.DevinID), "Create hello.txt containing PROBE-ONE"); n != 1 {
		t.Errorf("the first prompt was sent %d times", n)
	}
	if got := e.in.IDs(); !slices.Equal(got, []string{streamtest.DevinID}) {
		t.Errorf("streamed %v", got)
	}
}

func isExit(err error, code int) bool {
	var exit *agentrun.ExitCodeError
	return errors.As(err, &exit) && exit.Code == code
}

// newRun is e with a fake devin that hasn't run yet, on the same database.
func newRun(t *testing.T, e *env) *env {
	t.Helper()
	dir := os.Getenv(sessionsDirEnv)
	d := streamtest.NewFakeDevin(t, cliFolder)
	t.Setenv(sessionsDirEnv, dir)
	t.Setenv("PATH", filepath.Dir(d.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	return &env{FakeDevin: d, t: t, repo: e.repo, in: e.in}
}

func TestRefusals(t *testing.T) {
	e := newEnv(t)
	e.Store(t, "one", e.repo, 5, firstTurn)
	e.Store(t, "two", e.repo, 5, firstTurn)
	e.Store(t, "elsewhere", filepath.Dir(e.repo), 9, firstTurn)
	e.refuses("one and two were last active at the same time", "--", continueOption)
	e.refuses("not in this checkout", "--", resumeOption, "elsewhere")
	e.refuses("no such Devin session", "--", resumeOption, "nobody")
	e.refuses("not a valid Devin session ID", "--", resumeOption, "../one")
	e.refuses("--cloud", "--", cloudOption)
	t.Setenv(sessionStoreEnv, filesStore)
	e.refuses("DEVIN_SESSION_STORE=files")
	t.Setenv(sessionStoreEnv, "")
	t.Setenv(sessionsDirEnv, "relative")
	e.refuses("absolute path")
}

// Two sessions new in the folder: neither is sent.
func TestTwoNewSessionsStreamNothing(t *testing.T) {
	e := newEnv(t)
	quit := e.start()
	e.AtOnce(t, func() {
		e.Store(t, "one", e.repo, 5, firstTurn)
		e.Store(t, "two", e.repo, 5, firstTurn)
	})
	if err := quit(exitZero); err != nil {
		t.Fatal(err)
	}
	if ids := e.in.IDs(); len(ids) != 0 || !strings.Contains(e.term.String(), "appeared together") {
		t.Errorf("streamed %v, printed:\n%s", ids, e.term.String())
	}
}

// A session log committed to the repository is never streamed as a session.
func TestRefusesPlantedLogs(t *testing.T) {
	e := newEnv(t)
	e.Store(t, "one", e.repo, 5, firstTurn)
	planted := filepath.Join(".entire", "tmp", "devin", "one.redacted.jsonl")
	if err := os.MkdirAll(filepath.Dir(planted), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(planted, []byte(`{"id":"p","role":"user","text":"PLANTED"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.CommandContext(t.Context(), "git", "add", "-f", planted).CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	e.refuses("git tracks", "--", resumeOption, "one")
	if err := Attach(t.Context(), agentrun.Options{}, "one", &e.term, &e.term); err == nil || !strings.Contains(err.Error(), "git tracks") {
		t.Errorf("attach: %v", err)
	}
	if rows, err := List(t.Context(), e.repo); err == nil || len(rows) != 0 {
		t.Errorf("listed %v, %v", rows, err)
	}
}
