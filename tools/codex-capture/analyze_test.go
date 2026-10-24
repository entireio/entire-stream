package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAnalyze(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name string, lines ...string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const thread = "019a0000-0000-7000-8000-000000000001"
	seq := map[string]int{}
	n := func(at int64, conn, method, params string) string {
		seq[conn]++
		return fmt.Sprintf(`{"at":%d,"conn":%q,"seq":%d,"msg":{"jsonrpc":"2.0","method":%q,"params":%s}}`, at, conn, seq[conn], method, params)
	}
	var lines []string
	// Both connections get the same notifications in this synthetic run.
	for _, conn := range []string{"observer", "subscriber"} {
		lines = append(lines,
			n(1000, conn, "thread/started", `{"thread":{"id":"`+thread+`","cwd":"/w","createdAt":1}}`),
			n(1100, conn, "item/started", `{"threadId":"`+thread+`","turnId":"t1","item":{"type":"agentMessage","id":"a1","text":""}}`),
			n(1200, conn, "item/agentMessage/delta", `{"threadId":"`+thread+`","turnId":"t1","itemId":"a1","delta":"h"}`),
			n(1300, conn, "item/agentMessage/delta", `{"threadId":"`+thread+`","turnId":"t1","itemId":"a1","delta":"i"}`),
			n(1400, conn, "item/completed", `{"threadId":"`+thread+`","turnId":"t1","item":{"type":"agentMessage","id":"a1","text":"hi"}}`),
			n(1500, conn, "item/started", `{"threadId":"`+thread+`","turnId":"t1","item":{"type":"commandExecution","id":"c1","command":"/bin/zsh -lc 'ls'","status":"inProgress"}}`),
			n(1600, conn, "item/commandExecution/outputDelta", `{"threadId":"`+thread+`","turnId":"t1","itemId":"c1","delta":"a\n"}`),
			n(1700, conn, "item/completed", `{"threadId":"`+thread+`","turnId":"t1","item":{"type":"commandExecution","id":"c1","command":"/bin/zsh -lc 'ls'","status":"completed","exitCode":0,"aggregatedOutput":"a\n"}}`),
		)
	}
	write("messages.jsonl", lines...)
	write("threads.jsonl",
		`{"at":1000,"thread":"`+thread+`","event":"started-notification"}`,
		`{"at":1050,"thread":"`+thread+`","event":"read-error","detail":"no rollout found"}`,
		`{"at":1150,"thread":"`+thread+`","event":"read-error","detail":"no rollout found"}`,
		`{"at":1250,"thread":"`+thread+`","event":"readable"}`,
		`{"at":1255,"thread":"`+thread+`","event":"subscribing"}`,
		`{"at":1260,"thread":"`+thread+`","event":"subscribed"}`,
	)
	write("history-"+thread+".json", `{"pages":[{"data":[{"id":"t1","items":[{"type":"userMessage","id":"u1"},{"type":"agentMessage","id":"a1","text":"hi"},{"type":"commandExecution","id":"c1"}]}]}]}`)
	write("rollout-"+thread+".jsonl",
		`{"timestamp":"t","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"AgentMessage","id":"a1","content":[{"type":"output_text","text":"hi"}]}}}`,
		`{"timestamp":"t","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":{"type":"CommandExecution","id":"c1","command":["/bin/zsh","-lc","ls"],"exit_code":0,"aggregated_output":"a\n"}}}`,
	)
	rep, err := analyze(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"thread/started to a non-subscribed client: yes",
		"item notifications to a non-subscribed client: yes",
		"live item IDs: 2", "history item IDs: 3", "rollout item IDs: 2",
		"in history only: u1",
		"a1 agentMessage/AgentMessage: text equal",
		`c1 command: live "/bin/zsh -lc 'ls'" rollout ["/bin/zsh","-lc","ls"]`,
		"readable after 250 ms, 2 read errors: no rollout found",
		"a1: item/started +0, item/agentMessage/delta +100, item/agentMessage/delta +200, item/completed +300",
	} {
		if !strings.Contains(rep, want) {
			t.Errorf("report lacks %q:\n%s", want, rep)
		}
	}
}
