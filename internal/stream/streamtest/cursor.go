package streamtest

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// CursorEnv clears Cursor's environment: the developer's own would move
// its folders (and CURSOR_DATA_DIR is refused).
func CursorEnv(t *testing.T) {
	t.Helper()
	for _, env := range []string{cursorDataDirEnv, cursorConfigDirEnv, xdgConfigHomeEnv} {
		t.Setenv(env, "")
	}
}

// WritingCursor is `entire stream cursor` on dir against api (LiveEnv), with
// a fake cursor-agent that records its arguments, takes its session ID from
// --new-session-id or --resume (or makes up SELF when it gets neither, or
// IGNORE_ID is set), makes the session's chat as Cursor does at launch
// (CHAT, with store.db and a meta.json of the folder it runs in), then runs
// body with T set to the session's transcript (in its folder TDIR, not made
// yet) and U1 ... A4, END set to Cursor transcript lines.
func WritingCursor(t *testing.T, dir, api, body string) FakeRun {
	t.Helper()
	base := t.TempDir()
	r := FakeRun{Home: filepath.Join(os.Getenv("HOME"), ".cursor"), ArgsFile: filepath.Join(base, "args")}
	fake := Script(t, "cursor-agent", `printf '%s\n' "$@" > '`+r.ArgsFile+`'
SELF=55555555-5555-4555-8555-555555555555
ID=
prev=
for a in "$@"; do
	case "$prev" in --new-session-id|--resume) ID=$a;; esac
	case "$a" in --new-session-id=*) ID=${a#--new-session-id=};; --resume=*) ID=${a#--resume=};; esac
	prev=$a
done
{ [ -z "$ID" ] || [ -n "$IGNORE_ID" ]; } && ID=$SELF
P=$(pwd -P)
if command -v md5sum >/dev/null; then H=$(printf %s "$P" | md5sum | cut -c1-32); else H=$(printf %s "$P" | md5 -q); fi
CHAT="$HOME/.cursor/chats/$H/$ID"
mkdir -p "$CHAT"
: > "$CHAT/store.db"
printf '{"schemaVersion":1,"createdAtMs":1,"updatedAtMs":2,"hasConversation":true,"cwd":"%s"}' "$P" > "$CHAT/meta.json"
FOLDER=$(printf %s "$P" | sed 's/[^a-zA-Z0-9][^a-zA-Z0-9]*/-/g; s/^-//; s/-$//')
TDIR="$HOME/.cursor/projects/$FOLDER/agent-transcripts/$ID"
T="$TDIR/$ID.jsonl"
U1='`+CursorU1+`'
A1='`+CursorA1+`'
A2='`+CursorA2+`'
U2='`+CursorU2+`'
A3='`+CursorA3+`'
A4='`+CursorA4+`'
END='`+CursorEnd+`'
`+body)
	LiveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	CursorEnv(t)
	t.Setenv("IGNORE_ID", "")
	r.Command = cursorCmd
	return r
}

// CursorChat writes chat id, run in cwd, to Cursor's session list in home
// (~/.cursor), updated at updatedMs, with a transcript of lines.
func CursorChat(t *testing.T, home, cwd, id string, updatedMs int, lines ...string) string {
	t.Helper()
	sum := md5.Sum([]byte(cwd))
	chat := filepath.Join(home, "chats", hex.EncodeToString(sum[:]), id)
	if err := os.MkdirAll(chat, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chat, "store.db"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	meta := fmt.Sprintf(`{"schemaVersion":1,"createdAtMs":1,"updatedAtMs":%d,"hasConversation":true,"cwd":%q}`, updatedMs, cwd)
	if err := os.WriteFile(filepath.Join(chat, "meta.json"), []byte(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	return CursorTranscript(t, home, cwd, id, lines...)
}

// CursorTranscript writes only a Cursor transcript under projects/ (no chats/
// entry), matching a Cursor IDE session.
func CursorTranscript(t *testing.T, home, cwd, id string, lines ...string) string {
	t.Helper()
	folder := strings.Trim(regexp.MustCompile(`[^a-zA-Z0-9]+`).ReplaceAllString(cwd, "-"), "-")
	file := filepath.Join(home, "projects", folder, "agent-transcripts", id, id+".jsonl")
	AppendTo(t, file, strings.Join(lines, "\n")+"\n")
	return file
}

// Cursor transcript lines (hand-written, in Cursor's shape: no IDs, no
// times, no tool results), two turns.
const (
	CursorU1  = `{"role":"user","message":{"content":[{"type":"text","text":"<user_query>\nlist the files\n</user_query>"}]}}`
	CursorA1  = `{"role":"assistant","message":{"content":[{"type":"text","text":"Listing them."},{"type":"tool_use","name":"Shell","input":{"command":"ls"}}]}}`
	CursorA2  = `{"role":"assistant","message":{"content":[{"type":"text","text":"There are two files."}]}}`
	CursorU2  = `{"role":"user","message":{"content":[{"type":"text","text":"<user_query>\nshow the first\n</user_query>"}]}}`
	CursorA3  = `{"role":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"path":"a.txt"}}]}}`
	CursorA4  = `{"role":"assistant","message":{"content":[{"type":"text","text":"It says hello."}]}}`
	CursorEnd = `{"type":"turn_ended","status":"success"}`
)
