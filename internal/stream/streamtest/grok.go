package streamtest

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"
)

// GrokTurn is a Grok turn: a prompt, a file written, an answer, its usage.
const GrokTurn = `{"timestamp":1798584367,"params":{"update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"hello"},"_meta":{"modelId":"grok-4.7","promptIndex":0}}}}
{"timestamp":1798584368,"params":{"update":{"sessionUpdate":"tool_call","toolCallId":"c1","title":"write","rawInput":{"file_path":"a.txt","content":"a"}}}}
{"timestamp":1798584369,"params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"completed","rawOutput":{"output_for_prompt":"written"}}}}
{"timestamp":1798584370,"params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}}}
{"timestamp":1798584371,"params":{"update":{"sessionUpdate":"turn_completed","usage":{"inputTokens":10,"outputTokens":2}}}}
`

// WriteGrokSession writes session id of the given kind ("" for a user's), run
// in cwd, into the Grok home, and returns its updates.jsonl.
func WriteGrokSession(t *testing.T, home, cwd, id, kind string) string {
	t.Helper()
	dir := filepath.Join(home, "sessions", url.PathEscape(cwd), id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"summary.json":  `{"info":{"id":"` + id + `","cwd":"` + cwd + `"},"session_kind":"` + kind + `"}`,
		"updates.jsonl": GrokTurn,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "updates.jsonl")
}

// WritingGrok is `entire stream grok` on dir against api (LiveEnv, with
// Grok's home in r.Home), with a fake grok that records its arguments, then
// runs body in the folder of the session it is given (--session-id, or
// --resume), with TURN set to a file holding GrokTurn.
func WritingGrok(t *testing.T, dir, api, body string) FakeRun {
	t.Helper()
	return writingGrok(t, dir, api, "1.0.60", `SESSION="$GROK_HOME"/sessions/$(pwd -P | sed 's#/#%2F#g')/$2
mkdir -p "$SESSION" && cd "$SESSION" || exit 1
`+body)
}

// WritingGrok2 is WritingGrok with a fake Grok 2. body runs in the folder of
// the session's transcript, with FILE set to its name.
func WritingGrok2(t *testing.T, dir, api, body string) FakeRun {
	t.Helper()
	return writingGrok(t, dir, api, "2.0.31", `FILE=$2.jsonl
PROJECT=$(pwd -P | sed -E 's/[^a-zA-Z0-9]+/-/g; s/^-//; s/-$//')
SESSION="$GROK_HOME"/agent-host/projects/$PROJECT/agent-transcripts/$2
mkdir -p "$SESSION" && cd "$SESSION" || exit 1
`+body)
}

func writingGrok(t *testing.T, dir, api, version, body string) FakeRun {
	t.Helper()
	base := t.TempDir()
	r := FakeRun{Home: filepath.Join(base, "grok-home"), ArgsFile: filepath.Join(base, "args"), Command: "grok"}
	turn := filepath.Join(base, "turn")
	if err := os.WriteFile(turn, []byte(GrokTurn), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := Script(t, r.Command, `if [ "$1" = --version ]; then echo 'grok `+version+` (test)'; exit; fi
printf '%s\n' "$@" > '`+r.ArgsFile+`'
TURN='`+turn+`'
`+body)
	LiveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	t.Setenv(GrokHomeEnv, r.Home)
	return r
}
