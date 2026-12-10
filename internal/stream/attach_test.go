package stream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

func clearCallerSessionEnvs(t *testing.T) {
	t.Helper()
	for _, c := range callerSessionEnvs {
		t.Setenv(c.env, "")
	}
}

func TestAttachFromEnv(t *testing.T) {
	clearCallerSessionEnvs(t)
	if _, _, err := attachFromEnv(); err == nil || !strings.Contains(err.Error(), "entire stream list --unstreamed") {
		t.Fatalf("no env vars: err = %v, want guidance", err)
	}

	t.Setenv("CLAUDE_CODE_SESSION_ID", "11111111-1111-4111-8111-111111111111")
	agent, id, err := attachFromEnv()
	if err != nil || agent != "claude" || id != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("one env var: (%q, %q, %v)", agent, id, err)
	}

	t.Setenv("CODEX_THREAD_ID", "22222222-2222-4222-8222-222222222222")
	if _, _, err := attachFromEnv(); err == nil || !strings.Contains(err.Error(), "multiple session environment variables") {
		t.Fatalf("two env vars: err = %v, want ambiguity error", err)
	}
}

func TestAttachArgErrors(t *testing.T) {
	clearCallerSessionEnvs(t)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"too many args", []string{attachCmd, "claude:a", "claude:b"}, "at most one"},
		{"bad agent", []string{attachCmd, "bogus:123"}, "unknown agent"},
		{"missing id", []string{attachCmd, "claude:"}, "missing the session ID"},
		{"subagent ref", []string{attachCmd, "claude:root:agent:sub"}, "is a subagent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Run(t.Context(), tc.args, strings.NewReader(""), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Run(%q) = %v, want %q", tc.args, err, tc.want)
			}
		})
	}
}

// Attaching to a Claude session replays its history, follows a live turn
// without claude on PATH, leaves the stream open when stopped, and resumes
// on the same stream (via CLAUDE_CODE_SESSION_ID) with zero duplicates.
func TestAttachClaudeStreamsHistoryLiveAndResumes(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	transcript := e.transcript(e.repo, id)
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 1))

	ctx1, cancel1 := context.WithCancel(t.Context())
	var out1, err1 streamtest.SyncBuffer
	done1 := make(chan error, 1)
	go func() {
		done1 <- Run(ctx1, []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out1, &err1)
	}()

	streamtest.WaitFor(t, "history delivered", func() bool {
		return len(e.in.Events(id)) >= 1
	})
	if !strings.Contains(out1.String(), "Streaming Claude session ("+id+") to Entire:") {
		t.Fatalf("stdout = %q, want live link line", out1.String())
	}
	historyCount := len(e.in.Events(id))

	// Live turn while attached.
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 2))
	streamtest.WaitFor(t, "live turn delivered", func() bool {
		return len(e.in.Events(id)) > historyCount
	})

	// Stop attaching: stream stays open (not closed).
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("first attach: %v (stderr=%q)", err, err1.String())
	}
	stored := e.in.Stored(id)
	if len(stored) == 0 || stored[len(stored)-1] == streamtest.KindClose {
		t.Fatalf("stored kinds = %v, want stream left open", stored)
	}
	beforeCount := len(e.in.Events(id))
	firstStreamIDs := e.in.StreamIDs(id)

	// A turn written while detached is picked up on re-attach via env var
	// on the same stream ID with no duplicate events.
	streamtest.AppendTo(t, transcript, streamtest.ClaudeLine(e.repo, id, 3))
	t.Setenv("CLAUDE_CODE_SESSION_ID", id)
	ctx2, cancel2 := context.WithCancel(t.Context())
	var out2, err2 streamtest.SyncBuffer
	done2 := make(chan error, 1)
	go func() {
		done2 <- Run(ctx2, []string{attachCmd}, strings.NewReader(""), &out2, &err2)
	}()
	streamtest.WaitFor(t, "resumed turn delivered", func() bool {
		return len(e.in.Events(id)) > beforeCount
	})
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("second attach: %v (stderr=%q)", err, err2.String())
	}
	if got := e.in.StreamIDs(id); len(got) != len(firstStreamIDs) {
		t.Fatalf("stream IDs = %v, want same single stream %v", got, firstStreamIDs)
	}
	if got := len(e.in.Events(id)); got <= beforeCount {
		t.Fatalf("event count = %d, want > %d", got, beforeCount)
	}
}

func TestAttachRefusesLockedSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	transcript := e.transcript(e.repo, id)
	streamtest.AppendTo(t, transcript, `{"type":"user","uuid":"u1","sessionId":"`+id+`","cwd":"`+strings.ReplaceAll(e.repo, `\`, `\\`)+`","timestamp":"2026-12-09T10:00:00Z","message":{"role":"user","content":"hi"}}`)

	// Hold the session's lock in-process.
	client := livestream.NewClient(livestream.Config{
		StateDir: e.repo + "/" + agentrun.StreamsDir,
		Holder:   "entire stream claude",
	})
	defer client.Close()
	if err := client.Claim(id); err != nil {
		t.Fatal(err)
	}

	var out, errout bytes.Buffer
	err := Run(t.Context(), []string{attachCmd, "claude:" + id}, strings.NewReader(""), &out, &errout)
	var locked *agentrun.SessionStreamedError
	if !errors.As(err, &locked) {
		t.Fatalf("err = %v, want *agentrun.SessionStreamedError", err)
	}
	if len(e.in.Events(id)) != 0 {
		t.Fatalf("events sent despite lock: %d", len(e.in.Events(id)))
	}
}

func TestAttachRefusesMissingSession(t *testing.T) {
	clearCallerSessionEnvs(t)
	_ = newListEnv(t)
	err := Run(t.Context(), []string{attachCmd, "claude:cccccccc-cccc-4ccc-8ccc-cccccccccccc"}, strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "the Claude session to attach") {
		t.Fatalf("err = %v, want missing Claude session error", err)
	}
}

func TestAttachPiStreamsWithoutPiOnPath(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	_ = streamtest.WritePiSession(t, e.piHome, e.repo)

	ctx, cancel := context.WithCancel(t.Context())
	var out, errout streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, "pi:" + streamtest.FakePiID}, strings.NewReader(""), &out, &errout)
	}()

	streamtest.WaitFor(t, "Pi history delivered", func() bool {
		return len(e.in.Events(streamtest.FakePiID)) >= 1
	})
	if !strings.Contains(out.String(), "Streaming Pi session ("+streamtest.FakePiID+") to Entire:") {
		t.Fatalf("stdout = %q, want Pi live link line", out.String())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("attach pi: %v (stderr=%q)", err, errout.String())
	}
}
