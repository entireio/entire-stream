package streamcmd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/pi"
)

const (
	piCmd = "pi"
	// fakePiID is the session ID in the fake pi's header.
	fakePiID = "0199fake-0000-7000-8000-000000000001"
)

// Pi entry lines the fake pi writes after its header.
const (
	piUserLine      = `{"type":"message","id":"u1","parentId":null,"timestamp":"2026-10-23T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hello"}],"timestamp":1761213601000}}`
	piAssistantLine = `{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-10-23T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"model":"m1","stopReason":"stop","timestamp":1761213602000}}`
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
	if len(got) == 0 || got[0] != kindOpen || got[len(got)-1] != kindClose || !slices.Contains(got, "config") {
		t.Fatalf("stored %v, want the session opened, its config, and closed\n%s", got, term.String())
	}
	if !strings.Contains(term.String(), "session "+fakePiID+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", term.String())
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
	if got := r.claudeArgs(t); got != nil {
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
	if got := r.claudeArgs(t); got != nil {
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
	folder := "--" + strings.ReplaceAll(strings.TrimPrefix(repo, "/"), "/", "-") + "--"
	file := filepath.Join(r.home, "sessions", folder, "2026-10-23T10-00-00-000Z_"+fakePiID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	header := `{"type":"session","version":3,"id":"` + fakePiID + `","timestamp":"2026-10-23T10:00:00.000Z","cwd":"` + repo + `"}`
	if err := os.WriteFile(file, []byte(header+"\n"+piUserLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "-c"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.claudeArgs(t), []string{"--session", file}; !slices.Equal(got, want) {
		t.Errorf("pi ran with %q, want %q", got, want)
	}
}
