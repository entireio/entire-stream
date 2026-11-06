//go:build !windows

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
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
	if err := os.WriteFile(entire, []byte("#!/bin/sh\necho tok-123\n"), 0o700); err != nil {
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
