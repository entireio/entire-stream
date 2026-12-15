//go:build !windows

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"
)

// Its fake entire is a shell script.

// A transcript with secrets replayed to the server, whose snapshot then
// shows them redacted, matches --check: the check compares with the
// transcript redacted as the stream redacts it. No request carries the
// secrets.
func TestCheckMatchesARedactedReplay(t *testing.T) {
	srv, api := newServer(t, "claude-code")
	dir := t.TempDir()
	file := filepath.Join(dir, "secrets.jsonl")
	data := strings.Join([]string{
		`{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"deploy with ` + fakeAWSKey + ` please"},"uuid":"00000000-0000-4000-8000-000000000001","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000001","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_01","type":"message","role":"assistant","content":[{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"psql ` + fakeDBURL + `"}}]},"uuid":"00000000-0000-4000-8000-000000000002","timestamp":"2026-03-18T00:03:15.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000002","isSidechain":false,"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_01","type":"tool_result","content":"connected to ` + fakeDBURL + ` as ` + fakeAWSKey + `"}]},"uuid":"00000000-0000-4000-8000-000000000003","timestamp":"2026-03-18T00:03:16.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000003","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_02","type":"message","role":"assistant","content":[{"type":"text","text":"Connected."}]},"uuid":"00000000-0000-4000-8000-000000000004","timestamp":"2026-03-18T00:03:17.992Z","cwd":"/repo","sessionId":"s1"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	entire := filepath.Join(dir, "entire")
	if err := os.WriteFile(entire, []byte("#!/bin/sh\ncase \"$1\" in redaction-config) echo '{\"scanners\":{\"betterleaks\":true,\"goredact\":false},\"pii\":{\"enabled\":false},\"user_rules_checked\":true}'; exit 0;; esac\necho tok-123\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	common := []string{"--transcript", file, "--session", "s1", "--api", api, "--repo-id", testRepoID, "--entire", entire}

	var out bytes.Buffer
	replayArgs := append([]string{"--work", filepath.Join(dir, "work.jsonl"), "--interval", "1ms", "--flush-timeout", "10s"}, common...)
	if err := run(t.Context(), replayArgs, &out, &out); err != nil {
		t.Fatalf("replay: %v\n%s", err, out.String())
	}
	srv.mu.Lock()
	sent := bytes.Join(srv.bodies, []byte("\n"))
	srv.mu.Unlock()
	for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
		if bytes.Contains(sent, []byte(secret)) {
			t.Errorf("a request carried the secret %q", secret)
		}
	}
	if !bytes.Contains(sent, []byte(redact.RedactedPlaceholder)) {
		t.Error("no request carries the placeholder")
	}

	out.Reset()
	if err := run(t.Context(), append([]string{"--check"}, common...), &out, &out); err != nil {
		t.Fatalf("check: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "MATCH") {
		t.Fatalf("check did not match:\n%s", out.String())
	}
}

// A Codex session's saved rollouts (item-path ones, as `entire stream
// codex` streams them), the first file and a resumed session's continuation, with
// secrets: replayed with --agent codex and --transcript given for each, in
// order, they stream as one transcript and --check matches; no request
// carries the secrets; the first file alone misses the resumed turn.
func TestCheckMatchesARedactedCodexReplay(t *testing.T) {
	srv, api := newServer(t, "codex")
	dir := t.TempDir()
	const id, window = "01a17007-0000-7000-8000-0000000000a1", "01a17007-0000-7000-8000-0000000000a2"
	first := filepath.Join(dir, "rollout-2030-01-02T03-04-05-"+id+".jsonl")
	next := filepath.Join(dir, "rollout-2030-01-03T09-00-00-"+id+"_"+window+".jsonl")
	turn := func(meta, n, prompt string) string {
		return strings.Join([]string{
			`{"timestamp":"2030-01-02T03:04:05.000Z","type":"session_meta","payload":{"id":"` + meta + `","cwd":"/repo","originator":"codex_cli_rs","source":"cli"}}`,
			`{"timestamp":"2030-01-02T03:04:06.000Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t` + n + `"}}`,
			`{"timestamp":"2030-01-02T03:04:06.000Z","type":"turn_context","payload":{"turn_id":"t` + n + `","model":"gpt-test"}}`,
			`{"timestamp":"2030-01-02T03:04:07.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t` + n + `","item":{"type":"UserMessage","id":"u` + n + `","content":[{"type":"text","text":"` + prompt + `"}]}}}`,
			`{"timestamp":"2030-01-02T03:04:09.000Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":100,"cached_input_tokens":60,"output_tokens":10}}}}`,
			`{"timestamp":"2030-01-02T03:04:10.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t` + n + `","item":{"type":"AgentMessage","id":"m` + n + `","content":[{"type":"Text","text":"reply ` + n + `"}]}}}`,
			`{"timestamp":"2030-01-02T03:04:12.000Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t` + n + `"}}`,
		}, "\n") + "\n"
	}
	for path, content := range map[string]string{
		first:                        turn(id, "1", "deploy with "+fakeAWSKey+" to "+fakeDBURL),
		next:                         turn(window, "2", "and again"),
		filepath.Join(dir, "entire"): "#!/bin/sh\ncase \"$1\" in redaction-config) echo '{\"scanners\":{\"betterleaks\":true,\"goredact\":false},\"pii\":{\"enabled\":false},\"user_rules_checked\":true}'; exit 0;; esac\necho tok-123\n",
	} {
		if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	common := []string{"--agent", "codex", "--session", "s1", "--api", api, "--repo-id", testRepoID, "--entire", filepath.Join(dir, "entire")}
	both := []string{"--transcript", first, "--transcript", next}

	var out bytes.Buffer
	replayArgs := append(append([]string{"--work", filepath.Join(dir, "work.jsonl"), "--interval", "1ms", "--flush-timeout", "10s"}, both...), common...)
	if err := run(t.Context(), replayArgs, &out, &out); err != nil {
		t.Fatalf("replay: %v\n%s", err, out.String())
	}
	srv.mu.Lock()
	sent := bytes.Join(srv.bodies, []byte("\n"))
	srv.mu.Unlock()
	for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
		if bytes.Contains(sent, []byte(secret)) {
			t.Errorf("a request carried the secret %q", secret)
		}
	}
	if !bytes.Contains(sent, []byte(redact.RedactedPlaceholder)) {
		t.Error("no request carries the placeholder")
	}
	out.Reset()
	if err := run(t.Context(), append(append([]string{"--check"}, both...), common...), &out, &out); err != nil ||
		!strings.Contains(out.String(), "MATCH") || !strings.Contains(out.String(), "snapshot messages 5") {
		t.Fatalf("check of both files: %v\n%s", err, out.String())
	}
	out.Reset()
	if err := run(t.Context(), append([]string{"--check", "--transcript", first}, common...), &out, &out); err == nil {
		t.Fatalf("the first file alone matched:\n%s", out.String())
	}
	if err := run(t.Context(), []string{"--transcript", first, "--transcript", next, "--check", "--session", "s1"}, &out, &out); err == nil ||
		!strings.Contains(err.Error(), "except for --agent codex") {
		t.Fatalf("two transcripts for claude: %v", err)
	}
}

// A Claude transcript with a turn anchor in each turn, replayed to a server
// that, like entire-api, stores anchors but makes no message of them,
// matches --check: the anchors are Convert lines but no snapshot messages,
// so they take no position and messageCount leaves them out.
func TestCheckMatchesAnAnchoredReplay(t *testing.T) {
	srv, api := newServer(t, "claude-code")
	dir := t.TempDir()
	const session = "8b89dece-0f9b-4965-8436-fcec80f5ea06"
	uuid := func(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }
	var lines []string
	for turn, prompt := range []string{"rename the flag", "and its test"} {
		n := turn * 3
		anchor, err := transcript.FormatTurnAnchor("claude-code", session, fmt.Sprintf("3f9c1a7b2e4%d", turn))
		if err != nil {
			t.Fatal(err)
		}
		content, err := json.Marshal([]string{anchor + "\n\nEntire is enabled for this repo."})
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines,
			`{"type":"user","message":{"role":"user","content":"`+prompt+`"},"uuid":"`+uuid(n+1)+`","timestamp":"2026-12-04T09:00:0`+strconv.Itoa(n+1)+`.000Z","sessionId":"`+session+`"}`,
			`{"type":"attachment","attachment":{"type":"hook_additional_context","content":`+string(content)+`,"hookName":"UserPromptSubmit","hookEvent":"UserPromptSubmit"},"uuid":"`+uuid(n+2)+`","timestamp":"2026-12-04T09:00:0`+strconv.Itoa(n+2)+`.000Z","sessionId":"`+session+`"}`,
			`{"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_0`+strconv.Itoa(turn)+`","type":"message","role":"assistant","content":[{"type":"text","text":"Done."}]},"uuid":"`+uuid(n+3)+`","timestamp":"2026-12-04T09:00:0`+strconv.Itoa(n+3)+`.000Z","sessionId":"`+session+`"}`,
		)
	}
	file := filepath.Join(dir, "anchored.jsonl")
	if err := os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	entire := filepath.Join(dir, "entire")
	if err := os.WriteFile(entire, []byte("#!/bin/sh\ncase \"$1\" in redaction-config) echo '{\"scanners\":{\"betterleaks\":true,\"goredact\":false},\"pii\":{\"enabled\":false},\"user_rules_checked\":true}'; exit 0;; esac\necho tok-123\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	common := []string{"--transcript", file, "--session", "s1", "--api", api, "--repo-id", testRepoID, "--entire", entire}

	var out bytes.Buffer
	replayArgs := append([]string{"--work", filepath.Join(dir, "work.jsonl"), "--interval", "1ms", "--flush-timeout", "10s"}, common...)
	if err := run(t.Context(), replayArgs, &out, &out); err != nil {
		t.Fatalf("replay: %v\n%s", err, out.String())
	}
	srv.mu.Lock()
	sent := bytes.Join(srv.bodies, []byte("\n"))
	srv.mu.Unlock()
	if got := bytes.Count(sent, []byte(`"op":"anchor"`)); got != 2 {
		t.Fatalf("requests carry %d anchor records, want 2", got)
	}
	out.Reset()
	if err := run(t.Context(), append([]string{"--check"}, common...), &out, &out); err != nil ||
		!strings.Contains(out.String(), "MATCH") || !strings.Contains(out.String(), "fold messages 4 (= session.messageCount 4)") {
		t.Fatalf("check: %v\n%s", err, out.String())
	}
}

// A Codex subagent's saved rollout takes the response_item path, as
// `entire stream codex` streams it: replayed as the root's child with
// --agent codex, --check matches for it, and for its parent's rollout (the
// item path). The pair is internal/codex's committed fixture.
func TestCheckMatchesACodexSubagentReplay(t *testing.T) {
	const root = "01a262f1-e510-71a3-88da-303e44e511cc"
	fixtures := filepath.Join("..", "..", "internal", "codex", "testdata", "subagent")
	for _, c := range []struct {
		name, session string
		extra         []string
	}{
		{"child.jsonl", root + ":agent:01a262f1-e743-7680-a699-d45293b8f3e8", []string{"--parent", root}},
		{"parent.jsonl", root, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, api := newServer(t, "codex")
			dir := t.TempDir()
			entire := filepath.Join(dir, "entire")
			if err := os.WriteFile(entire, []byte("#!/bin/sh\ncase \"$1\" in redaction-config) echo '{\"scanners\":{\"betterleaks\":true,\"goredact\":false},\"pii\":{\"enabled\":false},\"user_rules_checked\":true}'; exit 0;; esac\necho tok-123\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			common := append([]string{"--agent", "codex", "--transcript", filepath.Join(fixtures, c.name), "--session", c.session,
				"--api", api, "--repo-id", testRepoID, "--entire", entire}, c.extra...)
			var out bytes.Buffer
			replayArgs := append([]string{"--work", filepath.Join(dir, "work.jsonl"), "--interval", "1ms", "--flush-timeout", "10s"}, common...)
			if err := run(t.Context(), replayArgs, &out, &out); err != nil {
				t.Fatalf("replay: %v\n%s", err, out.String())
			}
			out.Reset()
			if err := run(t.Context(), append([]string{"--check"}, common...), &out, &out); err != nil || !strings.Contains(out.String(), "MATCH") {
				t.Fatalf("check: %v\n%s", err, out.String())
			}
		})
	}
}
