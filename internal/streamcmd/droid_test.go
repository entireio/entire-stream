package streamcmd

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	droidCmd = "droid"
	// fakeDroidID is the ID of the session the fake droid starts.
	fakeDroidID = "0d1efa4e-0000-4000-8000-000000000001"
	// resumedDroidID is a session that exists before droid runs.
	resumedDroidID = "0d1efa4e-0000-4000-8000-000000000002"
)

// Droid message lines the fake droid writes after its header.
const (
	droidUserLine      = `{"type":"message","id":"m-u1","timestamp":"2026-10-27T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hello"}]}}`
	droidAssistantLine = `{"type":"message","id":"m-a1","timestamp":"2026-10-27T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":7,"output_tokens":2}}}`
	droidUser2Line     = `{"type":"message","id":"m-u2","timestamp":"2026-10-27T10:00:03.000Z","message":{"role":"user","content":[{"type":"text","text":"thanks"}]}}`
)

// droidHeader is a session_start line of session id that ran in cwd, with
// more fields (a title, say) inside it.
func droidHeader(id, cwd, more string) string {
	return `{"type":"session_start","id":"` + id + `",` + more + `"version":2,"cwd":"` + cwd + `"}`
}

// droidFolder is Droid's session folder name for cwd.
func droidFolder(cwd string) string {
	return "-" + strings.ReplaceAll(strings.Trim(cwd, "/"), "/", "-")
}

// writingDroid is `entire stream droid` on dir against api (liveEnv, with
// Droid's home in r.home), with a fake droid that records its arguments,
// then runs body with ID set to the session it resumes (-r, --resume or
// resume <id>) or, for a new one, fakeDroidID; FILE to that session's file
// (found in any session folder, or new in the folder Droid names after the
// one it runs in); HDR to a header for ID and that folder; and USER,
// ASSISTANT and USER2 to message lines.
func writingDroid(t *testing.T, dir, api, body string) fakeRun {
	t.Helper()
	base := t.TempDir()
	r := fakeRun{home: filepath.Join(base, "factory-home"), argsFile: filepath.Join(base, "args")}
	fake := script(t, droidCmd, `printf '%s\n' "$@" > '`+r.argsFile+`'
ID=
prev=
for a in "$@"; do
	case "$prev" in -r|--resume|resume) case "$a" in -*) ;; *) ID=$a;; esac;; esac
	case "$a" in --resume=*) ID=${a#--resume=};; esac
	prev=$a
done
DIR=$(pwd -P)
SESSIONS='`+r.home+`/.factory/sessions'
if [ -n "$ID" ]; then
	FILE=$(ls "$SESSIONS"/*/"$ID".jsonl | head -n 1)
else
	ID=`+fakeDroidID+`
	FILE="$SESSIONS/-$(printf '%s' "$DIR" | sed 's#^/*##; s#/*$##' | tr -s / -)/$ID.jsonl"
	mkdir -p "$(dirname "$FILE")"
fi
HDR='{"type":"session_start","id":"'"$ID"'","title":"t","version":2,"cwd":"'"$DIR"'"}'
USER='`+droidUserLine+`'
ASSISTANT='`+droidAssistantLine+`'
USER2='`+droidUser2Line+`'
`+body)
	liveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(droidHomeEnv, r.home)
	r.args = []string{droidCmd}
	return r
}

// writeDroidSession writes session id, run in cwd, into cwd's session
// folder of Droid's home, modified at mod, and returns its file.
func writeDroidSession(t *testing.T, home, cwd, id string, mod time.Time) string {
	t.Helper()
	file := filepath.Join(home, ".factory", "sessions", droidFolder(cwd), id+".jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(droidHeader(id, cwd, `"title":"t",`)+"\n"+droidUserLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(file, mod, mod); err != nil {
		t.Fatal(err)
	}
	return file
}

// count is how many of kinds are kind.
func count(kinds []string, kind string) int {
	n := 0
	for _, k := range kinds {
		if k == kind {
			n++
		}
	}
	return n
}

// Droid starts a new session, launches a Worker beside it, and exits: the
// session, found as the new file in the launch folder's session folder, is
// streamed and closed; the Worker is not; droid's arguments pass unchanged;
// the run's log records the whole run.
func TestDroidNewSessionStreamsAndCloses(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingDroid(t, dir, api, `W="$(dirname "$FILE")/worker.jsonl"
printf '%s\n%s\n' '{"type":"session_start","id":"worker","callingSessionId":"`+fakeDroidID+`","version":2,"cwd":"'"$DIR"'"}' "$USER" > "$W"
printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"
`)
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", droidAutoOption, "low", "hello"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.agentArgs(t), []string{droidAutoOption, "low", "hello"}; !slices.Equal(got, want) {
		t.Errorf("droid ran with %q, want %q", got, want)
	}
	got := in.stored(fakeDroidID)
	if len(got) == 0 || got[0] != kindOpen || got[len(got)-1] != kindClose || count(got, kindRecords) != 2 {
		t.Fatalf("stored %v, want the session opened, its two messages, and closed\n%s", got, term.String())
	}
	if ids := in.ids(); len(ids) != 1 {
		t.Errorf("streamed sessions %q, want only %s", ids, fakeDroidID)
	}
	if !strings.Contains(statusLogs(t, dir), "session "+fakeDroidID+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", statusLogs(t, dir))
	}
	checkRunLog(t, dir, term.String(), droidBinName, fakeDroidID) // named once its file gave the ID
}

// Another droid's new session, written in the launch folder's session
// folder while the stream starts (credentials, the API) and so after the
// session was chosen but before droid is launched, is not taken for this
// droid's: the folder's files are noted just before launch.
func TestDroidSkipsASessionWrittenBeforeLaunch(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingDroid(t, dir, api, `printf '%s\n%s\n' "$HDR" "$USER" > "$FILE"
`)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	const foreignID = "0d1efa4e-0000-4000-8000-0000000000ff"
	folder := filepath.Join(r.home, ".factory", "sessions", droidFolder(repo))
	foreign := filepath.Join(folder, foreignID+".jsonl")
	// The fake entire writes it when the stream asks for a token.
	entire := script(t, "entire", `mkdir -p '`+folder+`'
[ -f '`+foreign+`' ] || printf '%s\n%s\n' '`+droidHeader(foreignID, repo, "")+`' '`+droidUserLine+`' > '`+foreign+`'
for a in "$@"; do [ "$a" = token ] && { echo tok-SECRET-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2
`)
	t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if _, err := os.Stat(foreign); err != nil {
		t.Fatalf("the fake entire wrote no session: %v", err)
	}
	if ids := in.ids(); !slices.Equal(ids, []string{fakeDroidID}) {
		t.Fatalf("streamed sessions %q, want only %s\n%s", ids, fakeDroidID, term.String())
	}
}

// A relative FACTORY_HOME_OVERRIDE is resolved against the folder entire
// stream runs in, and droid gets it so, absolute: droid may run in another
// folder (a resumed session runs where it ran), where the relative one
// would name another home.
func TestDroidGetsAnAbsoluteHome(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	envFile := filepath.Join(t.TempDir(), "env")
	r := writingDroid(t, dir, api, `printf '%s' "$FACTORY_HOME_OVERRIDE" > '`+envFile+`'
printf '%s\n%s\n' "$HDR" "$USER" > "$FILE"
`)
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(wd, r.home)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(droidHomeEnv, rel)
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	got, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != filepath.Join(wd, rel) {
		t.Errorf("droid's %s = %q, want %q", droidHomeEnv, got, filepath.Join(wd, rel))
	}
	if len(in.stored(fakeDroidID)) == 0 {
		t.Errorf("the session in %s was not streamed\n%s", r.home, term.String())
	}
}

// Droid rewrites its header line in place mid-session, longer and then
// shorter (a title, then lastCwd): the stream replays it and carries on,
// with every message once and no new stream.
func TestDroidHeaderRewritesKeepTheStream(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingDroid(t, dir, api, `printf '%s\n%s\n' "$HDR" "$USER" > "$FILE"
sleep 0.7
LONG='{"type":"session_start","id":"'"$ID"'","title":"t","sessionTitle":"A much longer generated title","isSessionTitleManuallySet":false,"version":2,"cwd":"'"$DIR"'"}'
printf '%s\n%s\n' "$LONG" "$USER" > "$FILE.new"
cat "$FILE.new" > "$FILE"
printf '%s\n' "$ASSISTANT" >> "$FILE"
sleep 0.7
SHORT='{"type":"session_start","id":"'"$ID"'","version":2,"cwd":"'"$DIR"'"}'
printf '%s\n%s\n%s\n' "$SHORT" "$USER" "$ASSISTANT" > "$FILE.new"
cat "$FILE.new" > "$FILE"
rm "$FILE.new"
sleep 0.7
printf '%s\n' "$USER2" >> "$FILE"
`)
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	got := in.stored(fakeDroidID)
	if len(got) == 0 || got[0] != kindOpen || got[len(got)-1] != kindClose || count(got, kindRecords) != 3 || count(got, kindOpen) != 1 {
		t.Fatalf("stored %v, want one open, the three messages once, and the close\n%s", got, term.String())
	}
	if streams := in.streamIDs(fakeDroidID); len(streams) != 1 {
		t.Fatalf("the session came on %d streams, want 1\n%s", len(streams), term.String())
	}
}

// -r <ID prefix> resumes the checkout's session: droid gets its full ID and
// runs where it ran, and the session is streamed.
func TestDroidResumeByID(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	ranIn := filepath.Join(t.TempDir(), "pwd")
	r := writingDroid(t, dir, api, `printf '%s\n' "$DIR" > '`+ranIn+`'
printf '%s\n' "$ASSISTANT" >> "$FILE"
`)
	writeDroidSession(t, r.home, sub, resumedDroidID, time.Now())
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "-r", resumedDroidID[:20], droidPrompt), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.agentArgs(t), []string{"-r", resumedDroidID, droidPrompt}; !slices.Equal(got, want) {
		t.Errorf("droid ran with %q, want %q", got, want)
	}
	if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
		t.Errorf("droid ran in %q (%v), want %s, where the session ran", got, err, sub)
	}
	if got := in.stored(resumedDroidID); count(got, kindRecords) != 2 || got[len(got)-1] != kindClose {
		t.Fatalf("stored %v, want both messages and the close\n%s", got, term.String())
	}
}

// --resume --last resumes the launch folder's newest session, given to
// droid by its ID.
func TestDroidResumeLast(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	r := writingDroid(t, dir, api, `printf '%s\n' "$ASSISTANT" >> "$FILE"`+"\n")
	writeDroidSession(t, r.home, repo, fakeDroidID, time.Now().Add(-time.Hour))
	writeDroidSession(t, r.home, repo, resumedDroidID, time.Now().Add(-time.Minute))
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", droidResumeCmd, droidLastOption), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.agentArgs(t), []string{droidResumeCmd, resumedDroidID}; !slices.Equal(got, want) {
		t.Errorf("droid ran with %q, want %q", got, want)
	}
	if got := in.stored(resumedDroidID); count(got, kindRecords) != 2 {
		t.Fatalf("stored %v, want the newest session's two messages\n%s", got, term.String())
	}
}

// What entire stream droid can't follow is refused before droid runs.
func TestDroidRefusals(t *testing.T) {
	dir := checkout(t)
	r := writingDroid(t, dir, "http://127.0.0.1:1", "")
	for _, args := range [][]string{
		{"-r"},
		{droidResumeCmd, droidForkOption},
		{droidForkOption, resumedDroidID},
		{"exec", "hi"},
		{"daemon"},
		{"-r", "https://app.factory.ai/sessions/" + resumedDroidID},
		{droidCwdOption, "/x"},
		{"-w"},
		{"-r", "unknown"},
		{droidResumeOption, droidLastOption}, // no session in the launch folder
	} {
		if err := Run(t.Context(), append(append(r.args, "--"), args...), strings.NewReader(""), io.Discard, io.Discard); err == nil {
			t.Errorf("droid %q was not refused", args)
		}
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("droid ran with %q", got)
	}
}

// attach droid:<id prefix> streams the checkout's Droid session until
// Ctrl-C, which leaves the stream open; list shows it with the others.
func TestAttachAndListDroid(t *testing.T) {
	e := newAttachEnv(t)
	home := os.Getenv(droidHomeEnv)
	now := time.Now()
	file := writeDroidSession(t, home, e.repo, resumedDroidID, now.Add(-time.Minute))
	writeDroidSession(t, home, "/elsewhere", fakeDroidID, now)
	piFile := writePiSession(t, e.piHome, e.repo)
	if err := os.Chtimes(piFile, now.Add(-time.Hour), now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{piListCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 || strings.Fields(lines[0])[0] != "droid:"+resumedDroidID || strings.Fields(lines[1])[0] != "pi:"+fakePiID {
		t.Fatalf("list printed\n%s\nwant droid:%s, then pi:%s\n%s", out.String(), resumedDroidID, fakePiID, errout.String())
	}

	appendTo(t, file, droidAssistantLine+"\n")
	stop := e.attach(t, "droid:"+resumedDroidID[:20])
	waitFor(t, "the Droid session's records", func() bool { return count(e.in.stored(resumedDroidID), kindRecords) == 2 })
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.stored(resumedDroidID); got[0] != kindOpen || slices.Contains(got, kindClose) {
		t.Fatalf("stored %v, want the session opened with its records and not closed\n%s", got, stderr)
	}
	if log := statusLogs(t, e.repo); !strings.Contains(log, "attached to Droid session "+resumedDroidID) {
		t.Errorf("attach does not say which Droid session it attached:\n%s", log)
	}
}
