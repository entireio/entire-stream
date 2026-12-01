//go:build windows

package agentrun

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/windows"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The job helper's roles: a session host that starts an agent with
// StartAgent, and that agent, which writes its pid and runs until killed.
const (
	jobRoleEnv = "ENTIRE_STREAM_TEST_JOB_ROLE"
	jobPIDEnv  = "ENTIRE_STREAM_TEST_JOB_PID"
)

// TestJobHelper is the host or the agent of TestHostDeathKillsTheAgent,
// as processes of their own.
func TestJobHelper(t *testing.T) {
	switch os.Getenv(jobRoleEnv) {
	case "host":
		agent := exec.Command(os.Args[0], "-test.run=^TestJobHelper$") //nolint:noctx // it must outlive nothing but this host
		agent.Env = append(os.Environ(), jobRoleEnv+"=agent")
		if _, err := StartAgent(agent); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println("ready")
		time.Sleep(time.Hour) // until killed
	case "agent":
		if err := os.WriteFile(os.Getenv(jobPIDEnv), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
			os.Exit(2)
		}
		time.Sleep(time.Hour) // until its job kills it
	default:
		t.Skip("the host and agent of TestHostDeathKillsTheAgent")
	}
}

// A session host that dies (killed) takes its agent with it: the agent's
// job object closes with the host's last handle and kills it.
func TestHostDeathKillsTheAgent(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "agent.pid")
	host := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestJobHelper$")
	host.Env = append(os.Environ(), jobRoleEnv+"=host", jobPIDEnv+"="+pidFile)
	out, err := host.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Process.Kill() }) //nolint:errcheck // ended already, normally
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "ready" {
		t.Fatalf("the host said %q, %v", line, err)
	}
	var pid int
	streamtest.WaitFor(t, "the agent's pid", func() bool {
		data, err := os.ReadFile(pidFile)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(string(data))
		return err == nil
	})
	t.Cleanup(func() { terminate(pid) }) // whatever the test found, no agent outlives it
	if !stillActive(pid) {
		t.Fatal("the agent isn't running")
	}
	if err := host.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = host.Wait() //nolint:errcheck // killed
	streamtest.WaitFor(t, "the agent to die with its host", func() bool { return !stillActive(pid) })
}

// stillActive reports whether process pid runs (its exit code is
// STILL_ACTIVE).
func stillActive(pid int) bool {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h) //nolint:errcheck // a query handle
	var code uint32
	if err := windows.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == 259 // STILL_ACTIVE
}

// terminate kills process pid if it still runs.
func terminate(pid int) {
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return // gone
	}
	_ = windows.TerminateProcess(h, 1) //nolint:errcheck // gone meanwhile is as good
	_ = windows.CloseHandle(h)         //nolint:errcheck // as above
}
