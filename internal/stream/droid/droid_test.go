package droid

import (
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Droid starts a new session, launches a Worker beside it, and exits: the
// session, found as the new file in the launch folder's session folder, is
// streamed and closed; the Worker is not; droid's arguments pass unchanged;
// the run's log records the whole run.
func TestDroidNewSessionStreamsAndCloses(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingDroid(t, dir, api, `W="$(dirname "$FILE")/worker.jsonl"
printf '%s\n%s\n' '{"type":"session_start","id":"worker","callingSessionId":"`+streamtest.FakeDroidID+`","version":2,"cwd":"'"$DIR"'"}' "$USER" > "$W"
printf '%s\n%s\n%s\n' "$HDR" "$USER" "$ASSISTANT" > "$FILE"
`)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", droidAutoOption, "low", "hello"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.AgentArgs(t), []string{droidAutoOption, "low", "hello"}; !slices.Equal(got, want) {
		t.Errorf("droid ran with %q, want %q", got, want)
	}
	got := in.Stored(streamtest.FakeDroidID)
	if len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose || streamtest.Count(got, streamtest.KindRecords) != 2 {
		t.Fatalf("stored %v, want the session opened, its two messages, and closed\n%s", got, term.String())
	}
	if ids := in.IDs(); len(ids) != 1 {
		t.Errorf("streamed sessions %q, want only %s", ids, streamtest.FakeDroidID)
	}
	if !strings.Contains(streamtest.StatusLogs(t, dir), "session "+streamtest.FakeDroidID+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", streamtest.StatusLogs(t, dir))
	}
	streamtest.CheckRunLog(t, dir, term.String(), droidBinName, streamtest.FakeDroidID, agentrun.Version()) // named once its file gave the ID
}

// Another droid's new session, written in the launch folder's session
// folder while the stream starts (credentials, the API) and so after the
// session was chosen but before droid is launched, is not taken for this
// droid's: the folder's files are noted just before launch.
func TestDroidSkipsASessionWrittenBeforeLaunch(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingDroid(t, dir, api, `printf '%s\n%s\n' "$HDR" "$USER" > "$FILE"
`)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	const foreignID = "0d1efa4e-0000-4000-8000-0000000000ff"
	folder := filepath.Join(r.Home, ".factory", "sessions", streamtest.DroidFolder(repo))
	foreign := filepath.Join(folder, foreignID+".jsonl")
	// The fake entire writes it when the stream asks for a token.
	entire := streamtest.Script(t, "entire", `mkdir -p '`+folder+`'
[ -f '`+foreign+`' ] || printf '%s\n%s\n' '`+streamtest.DroidHeader(foreignID, repo, "")+`' '`+streamtest.DroidUserLine+`' > '`+foreign+`'
case "$1" in redaction-config) echo '{"scanners":{"betterleaks":true,"goredact":false},"pii":{"enabled":false},"user_rules_checked":true}'; exit 0;; esac
for a in "$@"; do [ "$a" = token ] && { echo tok-SECRET-123; exit 0; }; done; echo "unexpected $*" >&2; exit 2
`)
	t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if _, err := os.Stat(foreign); err != nil {
		t.Fatalf("the fake entire wrote no session: %v", err)
	}
	if ids := in.IDs(); !slices.Equal(ids, []string{streamtest.FakeDroidID}) {
		t.Fatalf("streamed sessions %q, want only %s\n%s", ids, streamtest.FakeDroidID, term.String())
	}
}

// A relative FACTORY_HOME_OVERRIDE is resolved against the folder entire
// stream runs in, and droid gets it so, absolute: droid may run in another
// folder (a resumed session runs where it ran), where the relative one
// would name another home.
func TestDroidGetsAnAbsoluteHome(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	envFile := filepath.Join(t.TempDir(), "env")
	r := streamtest.WritingDroid(t, dir, api, `printf '%s' "$FACTORY_HOME_OVERRIDE" > '`+envFile+`'
printf '%s\n%s\n' "$HDR" "$USER" > "$FILE"
`)
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(wd, r.Home)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(droidHomeEnv, rel)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	got, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != filepath.Join(wd, rel) {
		t.Errorf("droid's %s = %q, want %q", droidHomeEnv, got, filepath.Join(wd, rel))
	}
	if len(in.Stored(streamtest.FakeDroidID)) == 0 {
		t.Errorf("the session in %s was not streamed\n%s", r.Home, term.String())
	}
}

// Droid rewrites its header line in place mid-session, longer and then
// shorter (a title, then lastCwd): the stream replays it and carries on,
// with every message once and no new stream.
func TestDroidHeaderRewritesKeepTheStream(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingDroid(t, dir, api, `printf '%s\n%s\n' "$HDR" "$USER" > "$FILE"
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
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	got := in.Stored(streamtest.FakeDroidID)
	if len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose || streamtest.Count(got, streamtest.KindRecords) != 3 || streamtest.Count(got, streamtest.KindOpen) != 1 {
		t.Fatalf("stored %v, want one open, the three messages once, and the close\n%s", got, term.String())
	}
	if streams := in.StreamIDs(streamtest.FakeDroidID); len(streams) != 1 {
		t.Fatalf("the session came on %d streams, want 1\n%s", len(streams), term.String())
	}
}

// -r <ID prefix> resumes the checkout's session: droid gets its full ID and
// runs where it ran, and the session is streamed.
func TestDroidResumeByID(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	ranIn := filepath.Join(t.TempDir(), "pwd")
	r := streamtest.WritingDroid(t, dir, api, `printf '%s\n' "$DIR" > '`+ranIn+`'
printf '%s\n' "$ASSISTANT" >> "$FILE"
`)
	streamtest.WriteDroidSession(t, r.Home, sub, streamtest.ResumedDroidID, time.Now())
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "-r", streamtest.ResumedDroidID[:20], droidPrompt), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.AgentArgs(t), []string{"-r", streamtest.ResumedDroidID, droidPrompt}; !slices.Equal(got, want) {
		t.Errorf("droid ran with %q, want %q", got, want)
	}
	if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
		t.Errorf("droid ran in %q (%v), want %s, where the session ran", got, err, sub)
	}
	if got := in.Stored(streamtest.ResumedDroidID); streamtest.Count(got, streamtest.KindRecords) != 2 || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want both messages and the close\n%s", got, term.String())
	}
}

// --resume --last resumes the launch folder's newest session, given to
// droid by its ID.
func TestDroidResumeLast(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingDroid(t, dir, api, `printf '%s\n' "$ASSISTANT" >> "$FILE"`+"\n")
	streamtest.WriteDroidSession(t, r.Home, repo, streamtest.FakeDroidID, time.Now().Add(-time.Hour))
	streamtest.WriteDroidSession(t, r.Home, repo, streamtest.ResumedDroidID, time.Now().Add(-time.Minute))
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", droidResumeCmd, droidLastOption), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, want := r.AgentArgs(t), []string{droidResumeCmd, streamtest.ResumedDroidID}; !slices.Equal(got, want) {
		t.Errorf("droid ran with %q, want %q", got, want)
	}
	if got := in.Stored(streamtest.ResumedDroidID); streamtest.Count(got, streamtest.KindRecords) != 2 {
		t.Fatalf("stored %v, want the newest session's two messages\n%s", got, term.String())
	}
}

// What entire stream droid can't follow is refused before droid runs.
func TestDroidRefusals(t *testing.T) {
	dir := streamtest.Checkout(t)
	r := streamtest.WritingDroid(t, dir, "http://127.0.0.1:1", "")
	for _, args := range [][]string{
		{"-r"},
		{droidResumeCmd, droidForkOption},
		{droidForkOption, streamtest.ResumedDroidID},
		{"-r", "https://app.factory.ai/sessions/" + streamtest.ResumedDroidID},
		{droidCwdOption, "/x"},
		{"-w"},
		{"-r", "unknown"},
		{droidResumeOption, droidLastOption}, // no session in the launch folder
	} {
		if err := Run(t.Context(), append(append(r.Args, "--"), args...), strings.NewReader(""), io.Discard, io.Discard); err == nil {
			t.Errorf("droid %q was not refused", args)
		}
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("droid ran with %q", got)
	}
}
