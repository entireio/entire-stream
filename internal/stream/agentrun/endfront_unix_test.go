//go:build unix

package agentrun

import (
	"bufio"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestEndWorkerStartHelper is re-executed by TestEndWorkerKeepsItsPipes as
// a worker: it starts, then runs a child that says what it got.
func TestEndWorkerStartHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_END_WORKER") != "1" {
		return
	}
	endWorkerStart()
	child := exec.CommandContext(t.Context(), "sh", "-c", `for fd in 3 4; do if { true >&$fd; } 2>/dev/null; then echo "fd $fd open"; fi; done; echo "marker=$`+endWorkerEnv+`"`)
	child.Stdout = os.Stdout
	if err := child.Run(); err != nil {
		t.Fatal(err)
	}
}

// The processes a worker starts (the entire CLI, opencode) get neither its
// pipes to the front nor its marker: a child holding the report open would
// hide the worker's exit from the front.
func TestEndWorkerKeepsItsPipes(t *testing.T) {
	frontR, frontW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer frontW.Close()
	reportR, reportW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reportR.Close()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEndWorkerStartHelper$")
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_END_WORKER=1", endWorkerEnv+"=1")
	cmd.ExtraFiles = []*os.File{frontR, reportW}
	out, err := cmd.Output()
	_ = frontR.Close()
	_ = reportW.Close()
	if err != nil {
		t.Fatalf("worker: %v\n%s", err, out)
	}
	if got := string(out); strings.Contains(got, "fd 3 open") || strings.Contains(got, "fd 4 open") || !strings.Contains(got, "marker=\n") {
		t.Fatalf("the worker's child got %q, want no fd 3 or 4 and no marker", got)
	}
	first, _ := bufio.NewReader(reportR).ReadString('\n') //nolint:errcheck // an empty read fails below
	if !strings.HasPrefix(first, "pid ") {
		t.Fatalf("the worker reported %q, want its pid", first)
	}
}

// A signal that reaches the front before the worker has said its pid (an
// early `/entire stream off`) is passed on once it has, not dropped.
func TestEndFrontPassesOnAnEarlySignal(t *testing.T) {
	signals, ended := make(chan os.Signal, 1), make(chan struct{})
	pids, exits := make(chan int, 1), make(chan int, 1)
	type sent struct {
		pid int
		sig syscall.Signal
	}
	got := make(chan sent, 4)
	done := make(chan error, 1)
	go func() {
		done <- endFrontLoop(signals, ended, pids, exits, func(pid int, sig syscall.Signal) { got <- sent{pid, sig} })
	}()
	signals <- syscall.SIGTERM
	time.Sleep(2 * endSignalWait) // stdin still open: off, not the host going
	pids <- 42
	select {
	case s := <-got:
		if s != (sent{42, syscall.SIGTERM}) {
			t.Fatalf("passed on %+v, want SIGTERM to 42", s)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the early SIGTERM was never passed on")
	}
	exits <- 0
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
