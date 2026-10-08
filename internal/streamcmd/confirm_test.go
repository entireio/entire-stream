package streamcmd

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

type consentReader struct {
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

func (r *consentReader) Read(p []byte) (int, error) {
	close(r.started)
	<-r.release
	defer close(r.finished)
	return copy(p, "yes\n"), nil
}

func TestConsentCancellationDoesNotAbandonRead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	in := &consentReader{started: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
	defer func() {
		select {
		case <-in.release:
		default:
			close(in.release)
		}
	}()
	result := make(chan error, 1)
	go func() { _, err := confirm(ctx, in); result <- err }()
	<-in.started
	cancel()
	// Arbitrary Reader cancellation is deliberately synchronous, not a promise
	// to return early while leaving an uninterruptible read behind.
	select {
	case err := <-result:
		t.Fatalf("returned before read finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(in.release)
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled yes accepted: %v", err)
		}
		select {
		case <-in.finished:
		default:
			t.Fatal("read still running after confirm returned")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("confirmation did not finish")
	}
}

func TestConsentInterruptExitsWithoutInstalling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("os.Process.Signal(os.Interrupt) is unsupported on Windows")
	}
	dir := checkout(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestConsentInterruptHelper$", "--", dir)
	cmd.Env = append(os.Environ(), "ENTIRE_STREAM_CONSENT_HELPER=1")
	// Keep input open and empty: exiting must not depend on newline/EOF.
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Error(err)
			}
			if _, err := cmd.Process.Wait(); err != nil {
				t.Error(err)
			}
		}
	})
	line, err := bufio.NewReader(stderr).ReadString('\n')
	if err != nil || !strings.Contains(line, "[y/N]") {
		t.Fatalf("no consent prompt: %q %v", line, err)
	}
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || ctx.Err() != nil {
		t.Fatalf("interrupt failed to exit promptly: %v (context %v)", err, ctx.Err())
	}
	if _, err := os.Stat(filepath.Join(dir, ".claude")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("interrupted consent changed settings: %v", err)
	}
}

func TestConsentInterruptHelper(t *testing.T) {
	if os.Getenv("ENTIRE_STREAM_CONSENT_HELPER") != "1" {
		return
	}
	// Same initial context as main. Run must not intercept SIGINT before consent.
	if err := Run(context.Background(), []string{cwdFlag, os.Args[len(os.Args)-1]}, os.Stdin, io.Discard, os.Stderr, true); err != nil {
		t.Fatal(err)
	}
	t.Fatal("observer unexpectedly started")
}
