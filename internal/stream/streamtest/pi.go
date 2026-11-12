package streamtest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	piCmd = "pi"
	// FakePiID is the session ID in the fake pi's header.
	FakePiID = "0199fake-0000-7000-8000-000000000001"
)

// Pi entry lines the fake pi writes after its header.
const (
	piUserLine      = `{"type":"message","id":"u1","parentId":null,"timestamp":"2026-10-23T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hello"}],"timestamp":1761213601000}}`
	PiAssistantLine = `{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-10-23T10:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"usage":{"input":7,"output":2,"cacheRead":0,"cacheWrite":0,"totalTokens":9},"model":"m1","stopReason":"stop","timestamp":1761213602000}}`
)

// WritingPi is `entire stream pi` on dir against api (LiveEnv, with Pi's
// home in r.Home), with a fake pi that records its arguments, then runs body
// with FILE set to its --session value, HDR to a session header (ID
// FakePiID, cwd the folder it runs in), USER to a user entry and ASSISTANT
// to an assistant entry of model m1.
func WritingPi(t *testing.T, dir, api, body string) FakeRun {
	t.Helper()
	base := t.TempDir()
	r := FakeRun{Home: filepath.Join(base, "pi-home"), ArgsFile: filepath.Join(base, "args")}
	fake := Script(t, piCmd, `printf '%s\n' "$@" > '`+r.ArgsFile+`'
FILE=
prev=
for a in "$@"; do
	[ "$prev" = --session ] && FILE=$a
	prev=$a
done
[ -n "$FILE" ] || { echo "no session file" >&2; exit 3; }
HDR='{"type":"session","version":3,"id":"`+FakePiID+`","timestamp":"2026-10-23T10:00:00.000Z","cwd":"'"$(pwd -P)"'"}'
USER='`+piUserLine+`'
ASSISTANT='`+PiAssistantLine+`'
`+body)
	LiveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(PiHomeEnv, r.Home)
	t.Setenv(piSessionDirEnv, "") // the developer's own would be refused
	r.Command = piCmd
	return r
}

// WritePiSession writes a session FakePiID that ran in cwd into cwd's
// session folder of Pi's home, named as Pi names it ("--", cwd without its
// leading / and with each / as -, "--"), and returns its file.
func WritePiSession(t *testing.T, home, cwd string) string {
	t.Helper()
	folder := "--" + strings.ReplaceAll(strings.TrimPrefix(cwd, "/"), "/", "-") + "--"
	file := filepath.Join(home, "sessions", folder, "2026-10-23T10-00-00-000Z_"+FakePiID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	header := `{"type":"session","version":3,"id":"` + FakePiID + `","timestamp":"2026-10-23T10:00:00.000Z","cwd":"` + cwd + `"}`
	if err := os.WriteFile(file, []byte(header+"\n"+piUserLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}
