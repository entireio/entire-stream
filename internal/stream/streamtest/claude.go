package streamtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// ClaudeLine is user message n of session id, run in cwd.
func ClaudeLine(cwd, id string, n int) string {
	line, err := json.Marshal(map[string]any{
		"parentUuid": nil, "isSidechain": false, "type": "user",
		"message":   map[string]string{"role": "user", "content": fmt.Sprintf("message %d", n)},
		"uuid":      fmt.Sprintf("00000000-0000-4000-8000-%012d", n),
		"timestamp": "2026-03-18T00:03:14.992Z", "cwd": cwd, "sessionId": id,
	})
	if err != nil {
		panic(err)
	}
	return string(line) + "\n"
}

// NoClaudeWrites checks that the checkout has no .claude folder and that
// the Claude home holds only the transcripts.
func NoClaudeWrites(t *testing.T, repo, home string, transcripts ...string) {
	t.Helper()
	if _, err := os.Lstat(filepath.Join(repo, ".claude")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s/.claude exists: %v", repo, err)
	}
	err := filepath.WalkDir(home, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !slices.Contains(transcripts, path) {
			t.Errorf("written in the Claude home: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// ClaudeProjectDir is Claude's project store name of a launch folder.
func ClaudeProjectDir(dir string) string {
	return regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(dir, "-")
}

// ClaudeUserLine is a Claude transcript line the adapter turns into a record.
const ClaudeUserLine = `{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"hello"},"uuid":"55d2b925-6228-4ab1-9a5f-9c31fb9f4a29","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}` + "\n"

// WritingClaude is `entire stream claude` on dir against api (LiveEnv), with a fake
// claude that records its arguments, then runs body with ID set to its
// session (its --session-id, --resume or -r), TRANSCRIPT to that session's
// transcript (in the project store of the folder it runs in), LINE to a
// transcript line and LOGS to the folder of the status logs.
func WritingClaude(t *testing.T, dir, api, body string) FakeRun {
	t.Helper()
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	r := FakeRun{Home: filepath.Join(base, "claude-home"), ArgsFile: filepath.Join(base, "args")}
	fake := Script(t, "claude", `printf '%s\n' "$@" > '`+r.ArgsFile+`'
ID=
prev=
for a in "$@"; do
	case "$prev" in --session-id|--resume|-r) ID=$a;; esac
	case "$a" in --resume=*) ID=${a#--resume=};; esac
	prev=$a
done
[ -n "$ID" ] || { echo "no session ID" >&2; exit 3; }
STORE='`+r.Home+`/projects/'"$(pwd -P | sed 's/[^a-zA-Z0-9]/-/g')"
mkdir -p "$STORE"
TRANSCRIPT="$STORE/$ID.jsonl"
LINE='`+strings.TrimSuffix(ClaudeUserLine, "\n")+`'
LOGS='`+filepath.Join(repo, logsDir)+`'
`+body)
	LiveEnv(t, dir, fake, api, r.Home)
	r.Command = claudeCmd
	return r
}
