package streamtest

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// WriteCodexRollout writes a one-turn rollout of Codex session id, run in
// cwd, where Codex saves it in its home home (sessions/YYYY/MM/DD).
func WriteCodexRollout(t *testing.T, home, id, cwd string) string {
	t.Helper()
	dir := filepath.Join(home, "sessions", "2030", "01", "02")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "rollout-2030-01-02T03-04-05-"+id+".jsonl")
	meta := fmt.Sprintf(`{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":%q,"cwd":%q,"source":"cli"}}`, id, cwd)
	turn := `{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"hi"}]}}}`
	if err := os.WriteFile(path, []byte(meta+"\n"+turn+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
