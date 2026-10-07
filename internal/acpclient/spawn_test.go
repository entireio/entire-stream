package acpclient

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"
)

// TestHelperProcess is not a real test: it is the fake agent that
// TestSpawnFakeAgent runs as a subprocess.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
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
