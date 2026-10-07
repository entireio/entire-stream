//go:build unix

package acpclient

import (
	"bufio"
	"context"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// lockedBuf is a goroutine-safe io.Writer that is not an *os.File, so
// os/exec copies the agent's stderr into it from a goroutine.
type lockedBuf struct {
	mu sync.Mutex
	b  []byte
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.b = append(l.b, p...)
	return len(p), nil
}

// An agent that leaves a child holding its stderr does not make Wait hang.
func TestWaitReturnsWhenChildHoldsStderr(t *testing.T) {
	c, cmd, err := SpawnStderr(context.Background(), newRecorder(), &lockedBuf{}, "sh", "-c", "sleep 20 & cat >/dev/null")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { KillGroup(cmd) })
	_ = c.Close()
	waited := make(chan error, 1)
	go func() {
		<-c.Done()
		waited <- cmd.Wait()
	}()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("Wait still blocked 5s after the agent exited")
	}
}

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
