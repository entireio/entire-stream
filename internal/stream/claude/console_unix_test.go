//go:build unix

package claude

import (
	"errors"
	"io"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A session host that dies (kill -9) leaves no Claude behind, nor what it
// runs (a tool's command), within about a second: even a Claude that
// ignores its stdin's EOF and SIGTERM. The session's next host logs
// host_gone.
func TestConsoleHostCrashLeavesNoClaude(t *testing.T) {
	for name, hang := range map[string]bool{"stdin EOF": false, "a Claude finishing its tool": true} {
		t.Run(name, func(t *testing.T) {
			sc := streamtest.ClaudeScenario{Hang: hang, Child: hang, Turns: map[string][]streamtest.FakeStep{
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
			var childPID int
			if hang {
				childPID = c.run.ChildPID(t)
			}
			killed := time.Now()
			streamtest.WaitFor(t, "claude gone", func() bool {
				return syscall.Kill(claudePID, 0) != nil && (childPID == 0 || syscall.Kill(childPID, 0) != nil)
			})
			if took := time.Since(killed); took > 3*time.Second {
				t.Fatalf("claude outlived its host by %v", took)
			}
			if hang {
				return // a resumed claude would hang as well: the restart is the other case's
			}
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
			if b := string(c.console.EventBody(id, "failure")); strings.Contains(b, "minVersion") {
				t.Fatalf("host_gone carries minVersion: %s", b)
			}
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
	err := Run(t.Context(), []string{"--", resumeOption, id}, strings.NewReader(""), out, out)
	if code, ok := errors.AsType[*agentrun.ExitCodeError](err); !ok || code.Code != 1 {
		t.Fatalf("Run = %v: want refused with exit 1 and nothing more to print", err)
	}
	want := "✗ The previous host on " + c.machine + " stopped; Entire will release the session within a minute. Try again shortly\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("printed\n%s\nwant\n%s", out.String(), want)
	}
}
