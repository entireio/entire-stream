//go:build unix

package acpclient

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestHelperProcess is not a real test: it is the fake agent that
// TestSpawnFakeAgent runs as a subprocess.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
	}
	if f := os.Getenv("GO_HELPER_PIDFILE"); f != "" {
		gc := exec.Command("sleep", "60")
		if err := gc.Start(); err != nil {
			os.Exit(1)
		}
		_ = os.WriteFile(f, []byte(fmt.Sprintf("%d %d", os.Getpid(), gc.Process.Pid)), 0o600)
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(sc.Bytes(), &m) != nil || m.Method != "initialize" {
			continue
		}
		fmt.Printf(`{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}`+"\n", m.ID)
	}
	os.Exit(0)
}

func TestSpawnFakeAgent(t *testing.T) {
	t.Setenv("GO_WANT_HELPER_PROCESS", "1")
	c, cmd, err := Spawn(context.Background(), newRecorder(), os.Args[0], "-test.run=TestHelperProcess")
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		ProtocolVersion int `json:"protocolVersion"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	if err := c.Call(ctx, "initialize", map[string]int{"protocolVersion": 1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.ProtocolVersion != 1 {
		t.Fatalf("got %+v", got)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	wait(t, c.Done(), "read loop to end") // required before cmd.Wait
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case <-exited:
	case <-time.After(waitTimeout):
		_ = cmd.Process.Kill()
		t.Fatal("agent did not exit after Close")
	}
}

// TestSpawnIsolatesProcessGroup checks the agent is not in our process group
// (so terminal Ctrl-C misses it) and that cancelling ctx kills its children.
func TestSpawnIsolatesProcessGroup(t *testing.T) {
	t.Setenv("GO_WANT_HELPER_PROCESS", "1")
	pidFile := filepath.Join(t.TempDir(), "pids")
	t.Setenv("GO_HELPER_PIDFILE", pidFile)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, cmd, err := Spawn(ctx, newRecorder(), os.Args[0], "-test.run=TestHelperProcess")
	if err != nil {
		t.Fatal(err)
	}
	var agentPid, childPid int
	deadline := time.Now().Add(waitTimeout)
	for {
		b, _ := os.ReadFile(pidFile)
		if f := strings.Fields(string(b)); len(f) == 2 {
			agentPid, _ = strconv.Atoi(f[0])
			childPid, _ = strconv.Atoi(f[1])
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("helper did not report pids")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if agentPid != cmd.Process.Pid {
		t.Fatalf("pid file %d != cmd pid %d", agentPid, cmd.Process.Pid)
	}
	pg, err := syscall.Getpgid(agentPid)
	if err != nil {
		t.Fatal(err)
	}
	if pg == syscall.Getpgrp() {
		t.Fatal("agent shares our process group")
	}
	cancel()
	wait(t, c.Done(), "read loop to end")
	_ = cmd.Wait()
	for syscall.Kill(childPid, 0) == nil {
		if time.Now().After(deadline.Add(waitTimeout)) {
			t.Fatal("grandchild survived cancel")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
