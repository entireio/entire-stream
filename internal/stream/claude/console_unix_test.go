//go:build unix

package claude

import (
	"io"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A session host that dies (kill -9) leaves no Claude behind: it ends on
// its stdin's EOF, or, on Linux, with its parent (Pdeathsig) even when it
// ignores that. The session's next host logs host_gone.
func TestConsoleHostCrashLeavesNoClaude(t *testing.T) {
	for name, hang := range map[string]bool{"stdin EOF": false, "Pdeathsig": true} {
		t.Run(name, func(t *testing.T) {
			if hang && runtime.GOOS != "linux" {
				t.Skip("Pdeathsig is Linux's")
			}
			sc := streamtest.ClaudeScenario{Hang: hang, Turns: map[string][]streamtest.FakeStep{
				"wait": {{Tool: "Bash", ID: "toolu_w", Block: true}}, "*": {{Text: "ok"}}, //nolint:goconst // the scenario's values
			}}
			c := startConsoleCmd(t, streamtest.ConsoleOptions{}, sc)
			id := c.run.SessionID(t)
			claudePID := c.run.PID(t)
			c.say(t, "wait")
			c.waitOut(t, "● Bash")
			host, ok := agentrun.FindHost(id)
			if !ok {
				t.Fatal("no host")
			}
			if err := syscall.Kill(host.PID, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			streamtest.WaitFor(t, "claude gone", func() bool { return syscall.Kill(claudePID, 0) != nil })
			c.console.HostOffline(id)        // 45 s without a heartbeat
			if err := <-c.done; err != nil { // its terminal sees the host gone
				t.Logf("the terminal: %v", err)
			}
			c.done <- nil
			out := &streamtest.SyncBuffer{}
			inR, inW := io.Pipe()
			done := make(chan error, 1)
			go func() { done <- Run(t.Context(), []string{"--", resumeOption, id}, inR, out, out) }() // claude:<id>
			streamtest.WaitFor(t, "host_gone logged", func() bool {
				return strings.Contains(string(c.console.EventBody(id, "failure")), `"kind":"host_gone"`)
			})
			if _, err := io.WriteString(inW, "/exit\n"); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Right after a host crashed, entire-api still holds the session for it
// (until 45 s without a heartbeat): the refusal says so, rather than that
// the session runs on this very machine.
func TestConsoleRestartRightAfterACrash(t *testing.T) {
	c := startConsoleCmd(t, streamtest.ConsoleOptions{}, okTurn)
	id := c.run.SessionID(t)
	host, ok := agentrun.FindHost(id)
	if !ok {
		t.Fatal("no host")
	}
	if err := syscall.Kill(host.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-c.done //nolint:errcheck // its terminal sees the host gone
	c.done <- nil
	out := &streamtest.SyncBuffer{}
	if err := Run(t.Context(), []string{"--", resumeOption, id}, strings.NewReader(""), out, out); err == nil {
		t.Fatal("a second host took the session entire-api still holds")
	}
	want := "✗ The previous host on " + c.machine + " stopped; Entire will release the session within a minute. Try again shortly\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("printed\n%s\nwant\n%s", out.String(), want)
	}
}
