package agentrun

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	agentExitEnv = "STREAMCMD_TEST_AGENT_EXIT" // TestAgentHelper's exit code
	crashLogEnv  = "STREAMCMD_TEST_CRASH_LOG"  // TestCrashHelper's status log
)

// TestAgentHelper is an agent that outlives its follow: run as `<test
// binary> -test.run=^TestAgentHelper$` with agentExitEnv set, it runs a
// moment, then exits with that code.
func TestAgentHelper(t *testing.T) {
	code, err := strconv.Atoi(os.Getenv(agentExitEnv))
	if err != nil {
		t.Skip("run by TestLaunchWaitsForTheAgentWhenFollowPanics")
	}
	time.Sleep(500 * time.Millisecond)
	os.Exit(code)
}

// A follow that panics stops streaming, not entire stream: the agent, still
// its child, runs on until it exits, Launch returns its exit code, and the
// panic and its stack are in the session's log and the summary says
// streaming stopped.
func TestLaunchWaitsForTheAgentWhenFollowPanics(t *testing.T) {
	t.Parallel()
	log := filepath.Join(t.TempDir(), "claude-s1.log")
	var term bytes.Buffer
	status := NewStatus(&term, "Claude", claudeProgram, "")
	err := Launch(t.Context(), LaunchConfig{
		Bin:     os.Args[0],
		Args:    []string{"-test.run=^TestAgentHelper$"},
		Env:     []string{agentExitEnv + "=3"},
		Dir:     t.TempDir(),
		In:      strings.NewReader(""),
		Out:     io.Discard,
		Errout:  io.Discard,
		Program: claudeProgram,
		Status:  status,
		Log:     log,
		Follow: func(context.Context, <-chan struct{}) error {
			panic("boom")
		},
	})
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 3 {
		t.Fatalf("Launch = %v, want the agent's exit code 3: it was not waited for", err)
	}
	status.Summary(nil, t.TempDir())
	data, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"panic while following the claude session: boom", "launch_panic_test.go", "streaming stopped: panic: boom; claude keeps running unobserved"} {
		if !strings.Contains(string(data), want) {
			t.Errorf("log lacks %q:\n%s", want, data)
		}
	}
	if !strings.Contains(term.String(), "streaming stopped: panic: boom") {
		t.Errorf("summary = %q, want the stop", term.String())
	}
}

// TestCrashHelper crashes with its status log open: run as `<test binary>
// -test.run=^TestCrashHelper$` with crashLogEnv naming the log, it panics
// in a goroutine, which no recover reaches.
func TestCrashHelper(t *testing.T) {
	path := os.Getenv(crashLogEnv)
	if path == "" {
		t.Skip("run by TestStatusLogRecordsACrash")
	}
	s := NewStatus(io.Discard, "Claude", claudeProgram, "")
	if err := s.toLog(path); err != nil {
		t.Fatal(err)
	}
	go func() { panic("crash in a goroutine") }()
	time.Sleep(10 * time.Second)
}

// A crash of entire stream (a panic no recover reaches) leaves its stack in
// the session's log, not only on stderr, under the agent's TUI.
func TestStatusLogRecordsACrash(t *testing.T) {
	t.Parallel()
	log := filepath.Join(t.TempDir(), "claude-s1.log")
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCrashHelper$")
	cmd.Env = append(os.Environ(), crashLogEnv+"="+log)
	if err := cmd.Run(); err == nil {
		t.Fatal("the helper didn't crash")
	}
	data, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{runStarted, "panic: crash in a goroutine", "goroutine "} {
		if !strings.Contains(string(data), want) {
			t.Errorf("log lacks %q:\n%s", want, data)
		}
	}
}
