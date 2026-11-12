package streamtest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	droidCmd = "droid"
	// FakeDroidID is the ID of the session the fake droid starts.
	FakeDroidID = "0d1efa4e-0000-4000-8000-000000000001"
	// ResumedDroidID is a session that exists before droid runs.
	ResumedDroidID = "0d1efa4e-0000-4000-8000-000000000002"
)

// Droid message lines the fake droid writes after its header.
const (
	DroidUserLine      = `{"type":"message","id":"m-u1","timestamp":"2026-10-27T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hello"}]}}`
	DroidAssistantLine = `{"type":"message","id":"m-a1","timestamp":"2026-10-27T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":7,"output_tokens":2}}}`
	droidUser2Line     = `{"type":"message","id":"m-u2","timestamp":"2026-10-27T10:00:03.000Z","message":{"role":"user","content":[{"type":"text","text":"thanks"}]}}`
)

// DroidHeader is a session_start line of session id that ran in cwd, with
// more fields (a title, say) inside it.
func DroidHeader(id, cwd, more string) string {
	return `{"type":"session_start","id":"` + id + `",` + more + `"version":2,"cwd":"` + cwd + `"}`
}

// DroidFolder is Droid's session folder name for cwd.
func DroidFolder(cwd string) string {
	return "-" + strings.ReplaceAll(strings.Trim(cwd, "/"), "/", "-")
}

// WritingDroid is `entire stream droid` on dir against api (LiveEnv, with
// Droid's home in r.Home), with a fake droid that records its arguments,
// then runs body with ID set to the session it resumes (-r, --resume or
// resume <id>) or, for a new one, FakeDroidID; FILE to that session's file
// (found in any session folder, or new in the folder Droid names after the
// one it runs in); HDR to a header for ID and that folder; and USER,
// ASSISTANT and USER2 to message lines.
func WritingDroid(t *testing.T, dir, api, body string) FakeRun {
	t.Helper()
	base := t.TempDir()
	r := FakeRun{Home: filepath.Join(base, "factory-home"), ArgsFile: filepath.Join(base, "args")}
	fake := Script(t, droidCmd, `printf '%s\n' "$@" > '`+r.ArgsFile+`'
ID=
prev=
for a in "$@"; do
	case "$prev" in -r|--resume|resume) case "$a" in -*) ;; *) ID=$a;; esac;; esac
	case "$a" in --resume=*) ID=${a#--resume=};; esac
	prev=$a
done
DIR=$(pwd -P)
SESSIONS='`+r.Home+`/.factory/sessions'
if [ -n "$ID" ]; then
	FILE=$(ls "$SESSIONS"/*/"$ID".jsonl | head -n 1)
else
	ID=`+FakeDroidID+`
	FILE="$SESSIONS/-$(printf '%s' "$DIR" | sed 's#^/*##; s#/*$##' | tr -s / -)/$ID.jsonl"
	mkdir -p "$(dirname "$FILE")"
fi
HDR='{"type":"session_start","id":"'"$ID"'","title":"t","version":2,"cwd":"'"$DIR"'"}'
USER='`+DroidUserLine+`'
ASSISTANT='`+DroidAssistantLine+`'
USER2='`+droidUser2Line+`'
`+body)
	LiveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(DroidHomeEnv, r.Home)
	r.Command = droidCmd
	return r
}

// WriteDroidSession writes session id, run in cwd, into cwd's session
// folder of Droid's home, modified at mod, and returns its file.
func WriteDroidSession(t *testing.T, home, cwd, id string, mod time.Time) string {
	t.Helper()
	file := filepath.Join(home, ".factory", "sessions", DroidFolder(cwd), id+".jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(DroidHeader(id, cwd, `"title":"t",`)+"\n"+DroidUserLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(file, mod, mod); err != nil {
		t.Fatal(err)
	}
	return file
}

// Count is how many of kinds are kind.
func Count(kinds []string, kind string) int {
	n := 0
	for _, k := range kinds {
		if k == kind {
			n++
		}
	}
	return n
}
