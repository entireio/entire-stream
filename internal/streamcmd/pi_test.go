package streamcmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

const (
	piCmd = "pi"
	// fakePiID is the session ID in the fake pi's header.
	fakePiID = "0199fake-0000-7000-8000-000000000001"
)

// Pi entry lines the fake pi writes after its header.
const (
	piUserLine      = `{"type":"message","id":"u1","parentId":null,"timestamp":"2026-10-23T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hello"}],"timestamp":1761213601000}}`
	piAssistantLine = `{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-10-23T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"usage":{"input":7,"output":2,"cacheRead":0,"cacheWrite":0,"totalTokens":9},"model":"m1","stopReason":"stop","timestamp":1761213602000}}`
)

// writingPi is `entire stream pi` on dir against api (liveEnv, with Pi's
// home in r.home), with a fake pi that records its arguments, then runs body
// with FILE set to its --session value, HDR to a session header (ID
// fakePiID, cwd the folder it runs in), USER to a user entry and ASSISTANT
// to an assistant entry of model m1.
func writingPi(t *testing.T, dir, api, body string) fakeRun {
	t.Helper()
	base := t.TempDir()
	r := fakeRun{home: filepath.Join(base, "pi-home"), argsFile: filepath.Join(base, "args")}
	fake := script(t, piCmd, `printf '%s\n' "$@" > '`+r.argsFile+`'
FILE=
prev=
for a in "$@"; do
	[ "$prev" = --session ] && FILE=$a
	prev=$a
done
[ -n "$FILE" ] || { echo "no session file" >&2; exit 3; }
HDR='{"type":"session","version":3,"id":"`+fakePiID+`","timestamp":"2026-10-23T10:00:00.000Z","cwd":"'"$(pwd -P)"'"}'
USER='`+piUserLine+`'
ASSISTANT='`+piAssistantLine+`'
`+body)
	liveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(piHomeEnv, r.home)
	t.Setenv(piSessionDirEnv, "") // the developer's own would be refused
	r.args = []string{piCmd}
	return r
}

// Pi writes its session and exits: the session is streamed, its model sent
// as a config event, and closed on the server.
func TestPiExitClosesTheSession(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingPi(t, dir, api, `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	got := in.stored(fakePiID)
	if len(got) == 0 || got[0] != kindOpen || got[len(got)-1] != kindClose || !slices.Contains(got, kindConfig) {
		t.Fatalf("stored %v, want the session opened, its config, and closed\n%s", got, term.String())
	}
	if !strings.Contains(term.String(), "session "+fakePiID+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", term.String())
	}
}

// The stream state is per session: Pi streams beside another observer's
// session; a resumed Pi session another observer streams is refused before
// pi starts, and a new one that turns out to be held fails to start its
// stream, which the summary says.
func TestPiBesideAnotherObserver(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(dir, streamsDir)})
	defer held.Close()
	if err := held.Claim("66666666-6666-4666-8666-666666666666"); err != nil {
		t.Fatal(err)
	}
	write := `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"` + "\n"
	r := writingPi(t, dir, api, write)
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("beside a held Claude session: %v\n%s", err, term.String())
	}
	if got := in.stored(fakePiID); len(got) == 0 || got[len(got)-1] != kindClose {
		t.Fatalf("stored %v, want the Pi session streamed and closed\n%s", got, term.String())
	}

	if err := held.Claim(fakePiID); err != nil {
		t.Fatal(err)
	}
	r = writingPi(t, dir, api, write)
	file := writePiSession(t, r.home, repo)
	err = Run(t.Context(), append(r.args, "--", piSessionOption, file), strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, livestream.ErrSessionLocked) || !strings.Contains(err.Error(), "streams session "+fakePiID) {
		t.Fatalf("resuming a held session: err = %v, want the lock error", err)
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}

	r = writingPi(t, dir, api, write)
	term = syncBuffer{}
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("a new session: %v\n%s", err, term.String())
	}
	if !strings.Contains(term.String(), "Not streaming Pi session "+fakePiID+": cannot start its stream") {
		t.Errorf("summary does not say the held session's stream could not start:\n%s", term.String())
	}
}

// pi's exit code is the command's, and a pi that wrote nothing is reported.
func TestPiExitCode(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	r := writingPi(t, dir, api, "exit 4\n")
	var term syncBuffer
	err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term)
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != piCmd {
		t.Fatalf("err = %v, want pi's exit code 4\n%s", err, term.String())
	}
	if !strings.Contains(term.String(), "no Pi session was streamed") {
		t.Errorf("summary does not say nothing was streamed:\n%s", term.String())
	}
}

// Pi's session picker is refused before pi runs.
func TestPiRefusesThePicker(t *testing.T) {
	dir := checkout(t)
	r := writingPi(t, dir, "http://127.0.0.1:1", "")
	err := Run(t.Context(), append(r.args, "--", "-r"), strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "picker") {
		t.Fatalf("err = %v, want the picker refused", err)
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// A sessionDir setting in Pi's settings is refused before pi runs: Pi would
// write its session elsewhere.
func TestPiRefusesSessionDirSetting(t *testing.T) {
	dir := checkout(t)
	r := writingPi(t, dir, "http://127.0.0.1:1", "")
	if err := os.MkdirAll(r.home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.home, "settings.json"), []byte(`{"sessionDir":"/x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	err := Run(t.Context(), r.args, strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, pi.ErrSessionDirSet) {
		t.Fatalf("err = %v, want %v", err, pi.ErrSessionDirSet)
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// The sessionDir setting is refused before --session looks for the session:
// the refusal names the setting, not a session missing from the default
// folders.
func TestPiRefusesSessionDirBeforeLookup(t *testing.T) {
	dir := checkout(t)
	r := writingPi(t, dir, "http://127.0.0.1:1", "")
	if err := os.MkdirAll(r.home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.home, "settings.json"), []byte(`{"sessionDir":"/x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{piSessionOption, "0199abcd"}, {"-c"}} {
		err := Run(t.Context(), append(append(r.args, "--"), args...), strings.NewReader(""), io.Discard, io.Discard)
		if !errors.Is(err, pi.ErrSessionDirSet) {
			t.Errorf("pi %q: err = %v, want %v", args, err, pi.ErrSessionDirSet)
		}
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// PI_CODING_AGENT_SESSION_DIR, which Pi takes over the setting, is refused
// the same way.
func TestPiRefusesSessionDirEnv(t *testing.T) {
	dir := checkout(t)
	r := writingPi(t, dir, "http://127.0.0.1:1", "")
	t.Setenv(piSessionDirEnv, "/x")
	err := Run(t.Context(), append(r.args, "--", "-c"), strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, pi.ErrSessionDirSet) || !strings.Contains(err.Error(), piSessionDirEnv) {
		t.Fatalf("err = %v, want %v naming %s", err, pi.ErrSessionDirSet, piSessionDirEnv)
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// --continue resumes the newest session of the launch folder: pi gets it as
// --session <file>.
func TestPiContinueResumesTheNewest(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	_, api := newIngest(t)
	r := writingPi(t, dir, api, "")
	file := writePiSession(t, r.home, repo)
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "-c"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.agentArgs(t), []string{"--session", file}; !slices.Equal(got, want) {
		t.Errorf("pi ran with %q, want %q", got, want)
	}
}

// --continue whose newest session has an ID the stream can't take (Pi
// accepts any string) is refused before pi runs, naming the file Pi would
// continue rather than calling it no session header.
func TestPiContinueRefusesAnInvalidID(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	r := writingPi(t, dir, "http://127.0.0.1:1", "")
	file := writePiSession(t, r.home, repo)
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, bytes.Replace(data, []byte(`"id":"`+fakePiID+`"`), []byte(`"id":"a.b"`), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	err = Run(t.Context(), append(r.args, "--", "-c"), strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, pi.ErrInvalidID) || !strings.Contains(err.Error(), file) {
		t.Fatalf("err = %v, want %v naming %s", err, pi.ErrInvalidID, file)
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// writePiSession writes a session fakePiID that ran in cwd into cwd's
// session folder of Pi's home, named as Pi names it ("--", cwd without its
// leading / and with each / as -, "--"), and returns its file.
func writePiSession(t *testing.T, home, cwd string) string {
	t.Helper()
	folder := "--" + strings.ReplaceAll(strings.TrimPrefix(cwd, "/"), "/", "-") + "--"
	file := filepath.Join(home, "sessions", folder, "2026-10-23T10-00-00-000Z_"+fakePiID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	header := `{"type":"session","version":3,"id":"` + fakePiID + `","timestamp":"2026-10-23T10:00:00.000Z","cwd":"` + cwd + `"}`
	if err := os.WriteFile(file, []byte(header+"\n"+piUserLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

// `entire stream pi -- --session <ID prefix>` run at the checkout root, for
// a session that ran in a folder inside it, launches pi in that folder and
// says so; a sessionDir setting of that folder is then refused before pi
// runs: Pi reads its project settings where it runs.
func TestPiResumeRunsWhereTheSessionRan(t *testing.T) {
	for _, tt := range []struct {
		name       string
		sessionDir bool // sub/.pi/settings.json sets sessionDir
	}{
		{name: "resumed in sub"},
		{name: "sub's sessionDir refused", sessionDir: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := checkout(t)
			repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
			if err != nil {
				t.Fatal(err)
			}
			sub := filepath.Join(repo, "sub")
			if err := os.MkdirAll(filepath.Join(sub, ".pi"), 0o700); err != nil {
				t.Fatal(err)
			}
			if tt.sessionDir {
				if err := os.WriteFile(filepath.Join(sub, ".pi", "settings.json"), []byte(`{"sessionDir":"/x"}`), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ranIn := filepath.Join(t.TempDir(), "pwd")
			_, api := newIngest(t)
			r := writingPi(t, dir, api, `pwd -P > '`+ranIn+`'
printf '%s\n' "$ASSISTANT" >> "$FILE"
`)
			file := writePiSession(t, r.home, sub)
			var term syncBuffer
			err = Run(t.Context(), append(r.args, "--", "--session", fakePiID[:8]), strings.NewReader(""), &term, &term)
			if tt.sessionDir {
				if !errors.Is(err, pi.ErrSessionDirSet) {
					t.Fatalf("err = %v, want %v\n%s", err, pi.ErrSessionDirSet, term.String())
				}
				if got := r.agentArgs(t); got != nil {
					t.Errorf("pi ran with %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got, want := r.agentArgs(t), []string{"--session", file}; !slices.Equal(got, want) {
				t.Errorf("pi ran with %q, want %q", got, want)
			}
			if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
				t.Errorf("pi ran in %q (%v), want %s where the session ran", got, err, sub)
			}
			if out := term.String(); !strings.Contains(out, "resuming Pi session "+fakePiID+" in sub, where it ran") {
				t.Errorf("the launch folder is not reported:\n%s", out)
			}
		})
	}
}

// piHome follows Pi's rule for $PI_CODING_AGENT_DIR.
func TestPiHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	abs := func(p string) string {
		a, err := filepath.Abs(p)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	for env, want := range map[string]string{
		"":         filepath.Join(home, ".pi", "agent"),
		"~":        home,
		"~/x":      filepath.Join(home, "x"),
		"~x":       abs("~x"),
		"rel/home": abs("rel/home"),
	} {
		if got, err := piHome(env); err != nil || got != want {
			t.Errorf("piHome(%q) = %q, %v; want %q", env, got, err, want)
		}
	}
}

// noStarter fails every Start: the refused session must never start.
type noStarter struct{}

func (noStarter) Start(context.Context, sessionsource.Transcript) (sessionsource.Session, error) {
	return nil, errors.New("started a refused session")
}

// The summary keeps the Pi refusal of a file whose header names another
// session, but not Claude's progress-like "Not streaming more Claude
// subagents" line.
func TestSummaryKeepsPiRefusalsOnly(t *testing.T) {
	t.Parallel()
	repo, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	folder := filepath.Join(home, "sessions", "--f--")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(folder, "s.jsonl")
	writeHeader := func(id string) {
		h := fmt.Sprintf(`{"type":"session","version":3,"id":%q,"timestamp":"t","cwd":%q}`, id, repo)
		if err := os.WriteFile(file, []byte(h+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeHeader("0199-aaaa")
	var term bytes.Buffer
	status := &statusWriter{w: &term, agent: "Pi", program: piCmd}
	logPath := filepath.Join(t.TempDir(), "stream.log")
	if err := status.toLog(logPath); err != nil {
		t.Fatal(err)
	}
	cfg := pi.Config{Repo: repo, PiHome: home, Report: status.line}
	s, err := pi.Expect(cfg, repo, file)
	if err != nil || s.ID != "0199-aaaa" {
		t.Fatalf("Expect = %+v, %v", s, err)
	}
	writeHeader("0199-bbbb") // replaced before Follow reads it
	claudeLimit := "Not streaming more Claude subagents of session c1: the limit is 256."
	status.line(claudeLimit)
	end := make(chan struct{})
	close(end)
	if err := pi.Follow(t.Context(), cfg, s, noStarter{}, end); err != nil {
		t.Fatal(err)
	}
	status.toTerminal()
	status.summary(nil, filepath.Join(t.TempDir(), "none.json"), logPath)
	out := term.String()
	if !strings.Contains(out, "header names session 0199-bbbb, not 0199-aaaa") {
		t.Errorf("summary lacks the Pi refusal:\n%s", out)
	}
	if strings.Contains(out, claudeLimit) {
		t.Errorf("summary has Claude's subagent limit:\n%s", out)
	}
}

// `entire stream claude` and `entire stream pi` running at once on one
// checkout each log to a file of their own: neither's lines reach the
// other's log (which one of them would rotate under the other), and each
// summary names its own.
func TestConcurrentRunsKeepTheirOwnLogs(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	done := filepath.Join(t.TempDir(), "done")
	// Pi first: writingClaude then sets Claude's home to its fake's.
	// pi runs until its session's start is in a log, claude until pi exited.
	p := writingPi(t, dir, api, `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"
for i in $(seq 400); do grep -rqs 'Streaming Pi session' '`+filepath.Join(repo, stateDir)+`' && break; sleep 0.05; done
`)
	c := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
for i in $(seq 400); do [ -e '`+done+`' ] && break; sleep 0.05; done
`)

	var claudeTerm syncBuffer
	claudeErr := make(chan error, 1)
	go func() { claudeErr <- Run(t.Context(), c.args, strings.NewReader(""), &claudeTerm, &claudeTerm) }()
	// Pi starts once Claude's session streams, while claude still runs.
	for i := 0; len(in.ids()) == 0; i++ {
		if i == 400 {
			t.Fatalf("Claude's session never streamed:\n%s", claudeTerm.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
	var piTerm syncBuffer
	piErr := Run(t.Context(), p.args, strings.NewReader(""), &piTerm, &piTerm)
	if err := os.WriteFile(done, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := <-claudeErr; err != nil {
		t.Fatalf("claude: %v\n%s", err, claudeTerm.String())
	}
	if piErr != nil {
		t.Fatalf("pi: %v\n%s", piErr, piTerm.String())
	}

	logOf := func(term, program string) string {
		t.Helper()
		m := regexp.MustCompile(`status while ` + program + ` ran: (\S+)`).FindStringSubmatch(term)
		if m == nil {
			t.Fatalf("the %s summary names no log:\n%s", program, term)
		}
		if !strings.HasPrefix(m[1], filepath.Join(repo, stateDir)+string(filepath.Separator)) {
			t.Errorf("%s's log %s is not under %s", program, m[1], stateDir)
		}
		return m[1]
	}
	claudeLog, piLog := logOf(claudeTerm.String(), claudeCmd), logOf(piTerm.String(), piCmd)
	if claudeLog == piLog {
		t.Fatalf("both runs log to %s", claudeLog)
	}
	for _, l := range []struct{ path, own, other string }{
		{claudeLog, "Streaming Claude session", "Streaming Pi session"},
		{piLog, "Streaming Pi session", "Streaming Claude session"},
	} {
		data, err := os.ReadFile(l.path)
		if err != nil || !strings.Contains(string(data), l.own) || strings.Contains(string(data), l.other) {
			t.Errorf("%s: %v; want %q and not %q in:\n%s", l.path, err, l.own, l.other, data)
		}
	}
}
