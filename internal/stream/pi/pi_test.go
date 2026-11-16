package pi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
	agent "github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Pi writes its session and exits: the session is streamed, its model sent
// as a config event, and closed on the server.
func TestPiExitClosesTheSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingPi(t, dir, api, `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	got := in.Stored(streamtest.FakePiID)
	if len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose || !slices.Contains(got, streamtest.KindConfig) {
		t.Fatalf("stored %v, want the session opened, its config, and closed\n%s", got, term.String())
	}
	if !strings.Contains(streamtest.StatusLogs(t, dir), "session "+streamtest.FakePiID+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", streamtest.StatusLogs(t, dir))
	}
}

// The stream state is per session: Pi streams beside another observer's
// session; a resumed Pi session another observer streams is refused before
// pi starts, and a new one that turns out to be held fails to start its
// stream, which the summary says.
func TestPiBesideAnotherObserver(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(dir, agentrun.StreamsDir)})
	defer held.Close()
	if err := held.Claim("66666666-6666-4666-8666-666666666666"); err != nil {
		t.Fatal(err)
	}
	write := `mkdir -p "$(dirname "$FILE")"; printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"` + "\n"
	r := streamtest.WritingPi(t, dir, api, write)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("beside a held Claude session: %v\n%s", err, term.String())
	}
	if got := in.Stored(streamtest.FakePiID); len(got) == 0 || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the Pi session streamed and closed\n%s", got, term.String())
	}

	if err := held.Claim(streamtest.FakePiID); err != nil {
		t.Fatal(err)
	}
	r = streamtest.WritingPi(t, dir, api, write)
	file := streamtest.WritePiSession(t, r.Home, repo)
	err = Run(t.Context(), append(r.Args, "--", piSessionOption, file), strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, livestream.ErrSessionLocked) || !strings.Contains(err.Error(), "session "+streamtest.FakePiID+" is already being streamed") {
		t.Fatalf("resuming a held session: err = %v, want the lock error", err)
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}

	r = streamtest.WritingPi(t, dir, api, write)
	term = streamtest.SyncBuffer{}
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("a new session: %v\n%s", err, term.String())
	}
	if !strings.Contains(term.String(), "Not streaming Pi session "+streamtest.FakePiID+": cannot start its stream") {
		t.Errorf("summary does not say the held session's stream could not start:\n%s", term.String())
	}
}

// pi's exit code is the command's; a new session pi never wrote has no ID,
// so no log, and the terminal says nothing either.
func TestPiExitCode(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingPi(t, dir, api, "exit 4\n")
	var term streamtest.SyncBuffer
	err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term)
	var exit *agentrun.ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != Name {
		t.Fatalf("err = %v, want pi's exit code 4\n%s", err, term.String())
	}
	if logs := streamtest.StatusLogs(t, dir); logs != "" || term.String() != "" {
		t.Errorf("a session never written left log %q and printed %q", logs, term.String())
	}
}

// Pi's session picker is refused before pi runs.
func TestPiRefusesThePicker(t *testing.T) {
	dir := streamtest.Checkout(t)
	r := streamtest.WritingPi(t, dir, "http://127.0.0.1:1", "")
	err := Run(t.Context(), append(r.Args, "--", "-r"), strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "picker") {
		t.Fatalf("err = %v, want the picker refused", err)
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// A sessionDir setting in Pi's settings is refused before pi runs: Pi would
// write its session elsewhere.
func TestPiRefusesSessionDirSetting(t *testing.T) {
	dir := streamtest.Checkout(t)
	r := streamtest.WritingPi(t, dir, "http://127.0.0.1:1", "")
	if err := os.MkdirAll(r.Home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.Home, "settings.json"), []byte(`{"sessionDir":"/x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	err := Run(t.Context(), r.Args, strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, agent.ErrSessionDirSet) {
		t.Fatalf("err = %v, want %v", err, agent.ErrSessionDirSet)
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// The sessionDir setting is refused before --session looks for the session:
// the refusal names the setting, not a session missing from the default
// folders.
func TestPiRefusesSessionDirBeforeLookup(t *testing.T) {
	dir := streamtest.Checkout(t)
	r := streamtest.WritingPi(t, dir, "http://127.0.0.1:1", "")
	if err := os.MkdirAll(r.Home, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.Home, "settings.json"), []byte(`{"sessionDir":"/x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{piSessionOption, "0199abcd"}, {"-c"}} {
		err := Run(t.Context(), append(append(r.Args, "--"), args...), strings.NewReader(""), io.Discard, io.Discard)
		if !errors.Is(err, agent.ErrSessionDirSet) {
			t.Errorf("pi %q: err = %v, want %v", args, err, agent.ErrSessionDirSet)
		}
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// PI_CODING_AGENT_SESSION_DIR, which Pi takes over the setting, is refused
// the same way.
func TestPiRefusesSessionDirEnv(t *testing.T) {
	dir := streamtest.Checkout(t)
	r := streamtest.WritingPi(t, dir, "http://127.0.0.1:1", "")
	t.Setenv(piSessionDirEnv, "/x")
	err := Run(t.Context(), append(r.Args, "--", "-c"), strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, agent.ErrSessionDirSet) || !strings.Contains(err.Error(), piSessionDirEnv) {
		t.Fatalf("err = %v, want %v naming %s", err, agent.ErrSessionDirSet, piSessionDirEnv)
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
}

// --continue resumes the newest session of the launch folder: pi gets it as
// --session <file>.
func TestPiContinueResumesTheNewest(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingPi(t, dir, api, "")
	file := streamtest.WritePiSession(t, r.Home, repo)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "-c"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.AgentArgs(t), []string{"--session", file}; !slices.Equal(got, want) {
		t.Errorf("pi ran with %q, want %q", got, want)
	}
}

// --continue whose newest session has an ID the stream can't take (Pi
// accepts any string) is refused before pi runs, naming the file Pi would
// continue rather than calling it no session header.
func TestPiContinueRefusesAnInvalidID(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	r := streamtest.WritingPi(t, dir, "http://127.0.0.1:1", "")
	file := streamtest.WritePiSession(t, r.Home, repo)
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, bytes.Replace(data, []byte(`"id":"`+streamtest.FakePiID+`"`), []byte(`"id":"a.b"`), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	err = Run(t.Context(), append(r.Args, "--", "-c"), strings.NewReader(""), io.Discard, io.Discard)
	if !errors.Is(err, agent.ErrInvalidID) || !strings.Contains(err.Error(), file) {
		t.Fatalf("err = %v, want %v naming %s", err, agent.ErrInvalidID, file)
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("pi ran with %q", got)
	}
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
			dir := streamtest.Checkout(t)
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
			_, api := streamtest.NewIngest(t)
			r := streamtest.WritingPi(t, dir, api, `pwd -P > '`+ranIn+`'
printf '%s\n' "$ASSISTANT" >> "$FILE"
`)
			file := streamtest.WritePiSession(t, r.Home, sub)
			var term streamtest.SyncBuffer
			err = Run(t.Context(), append(r.Args, "--", "--session", streamtest.FakePiID[:8]), strings.NewReader(""), &term, &term)
			if tt.sessionDir {
				if !errors.Is(err, agent.ErrSessionDirSet) {
					t.Fatalf("err = %v, want %v\n%s", err, agent.ErrSessionDirSet, term.String())
				}
				if got := r.AgentArgs(t); got != nil {
					t.Errorf("pi ran with %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got, want := r.AgentArgs(t), []string{"--session", file}; !slices.Equal(got, want) {
				t.Errorf("pi ran with %q, want %q", got, want)
			}
			if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
				t.Errorf("pi ran in %q (%v), want %s where the session ran", got, err, sub)
			}
			if out := streamtest.StatusLogs(t, dir); !strings.Contains(out, "resuming Pi session "+streamtest.FakePiID+" in sub, where it ran") {
				t.Errorf("the launch folder is not reported:\n%s", out)
			}
		})
	}
}

// piHome follows Pi's rule for $PI_CODING_AGENT_DIR.
func TestPiHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home) // os.UserHomeDir's on Windows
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
	status := agentrun.NewStatus(&term, agent.AgentName, Name, agent.NotStreaming)
	cfg := agent.Config{Repo: repo, PiHome: home, Report: status.Line}
	s, err := agent.Expect(cfg, repo, file)
	if err != nil || s.ID != "0199-aaaa" {
		t.Fatalf("Expect = %+v, %v", s, err)
	}
	writeHeader("0199-bbbb") // replaced before Follow reads it
	claudeLimit := "Not streaming more Claude subagents of session c1: the limit is 256."
	status.Line(claudeLimit)
	end := make(chan struct{})
	close(end)
	if err := agent.Follow(t.Context(), cfg, s, noStarter{}, end); err != nil {
		t.Fatal(err)
	}
	status.Summary(nil, filepath.Join(t.TempDir(), "none.json"), false)
	out := term.String()
	if !strings.Contains(out, "header names session 0199-bbbb, not 0199-aaaa") {
		t.Errorf("summary lacks the Pi refusal:\n%s", out)
	}
	if strings.Contains(out, claudeLimit) {
		t.Errorf("summary has Claude's subagent limit:\n%s", out)
	}
}
