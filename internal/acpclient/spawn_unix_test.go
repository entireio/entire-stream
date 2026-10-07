//go:build unix

package acpclient

import (
	"bufio"
	"context"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A child that outlives the agent process itself is still killed by KillGroup.
func TestKillGroupKillsOrphanedChildren(t *testing.T) {
	cmd := exec.CommandContext(context.Background(), "sh", "-c", "sleep 60 & echo $!; exit 0")
	isolate(cmd)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait() // the agent itself is gone; its child is not
	if syscall.Kill(pid, 0) != nil {
		t.Fatal("grandchild already gone before KillGroup")
	}
	KillGroup(cmd)
	deadline := time.Now().Add(2 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if time.Now().After(deadline) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatal("grandchild survived KillGroup")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
