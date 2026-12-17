package agentrun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestDetachAttachHelper is re-executed by TestDetachAttachLifecycle to
// exercise startup success, error, timeout, and cancellation on every OS.
func TestDetachAttachHelper(_ *testing.T) {
	if !IsDetached() {
		return
	}
	mode := os.Getenv("ENTIRE_TEST_DETACH_MODE")
	switch mode {
	case "ok":
		fmt.Fprintln(os.Stdout, "ok live: session test-1 (Claude)")
		fmt.Fprintln(os.Stdout, detachedStreamingLine)
	case "unacked":
		fmt.Fprintln(os.Stdout, "ok live: session test-1 (Claude)")
		time.Sleep(30 * time.Second)
	case "died":
		fmt.Fprintln(os.Stdout, "ok live: session test-1 (Claude)")
		os.Exit(1)
	case "died-with-error":
		fmt.Fprintln(os.Stdout, "ok live: session test-1 (Claude)")
		fmt.Fprintln(os.Stdout, "error the server refused the session")
		os.Exit(1)
	case "noise-then-ok":
		fmt.Fprintln(os.Stdout, "ok live: session test-1 (Claude)")
		fmt.Fprintln(os.Stdout, "something else")
		time.Sleep(30 * time.Second)
	case "error":
		fmt.Fprintln(os.Stdout, "error session already locked")
		os.Exit(1)
	case "hang":
		time.Sleep(30 * time.Second)
	case "unexpected":
		fmt.Fprintln(os.Stdout, "garbage")
		os.Exit(1)
	}
}

func TestDetachAttachLifecycle(t *testing.T) {
	// The ack timeout is long except where a test waits it out: the other
	// paths return as soon as the worker writes streaming or exits.
	runModeAck := func(ctx context.Context, mode string, timeout, ackTimeout time.Duration) (string, error) {
		t.Setenv("ENTIRE_TEST_DETACH_MODE", mode)
		var out bytes.Buffer
		err := DetachAttach(ctx, DetachAttachConfig{
			Bin:        os.Args[0],
			Args:       []string{"-test.run=^TestDetachAttachHelper$"},
			Out:        &out,
			Timeout:    timeout,
			AckTimeout: ackTimeout,
		})
		return out.String(), err
	}
	runMode := func(ctx context.Context, mode string, timeout time.Duration) (string, error) {
		return runModeAck(ctx, mode, timeout, 10*time.Second)
	}
	// killWorker ends a worker left running, by the pid DetachAttach printed.
	killWorker := func(t *testing.T, out string) {
		t.Helper()
		m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out)
		if m == nil {
			t.Fatalf("stdout = %q, want a pid", out)
		}
		p, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if proc, err := os.FindProcess(p); err == nil {
				_ = proc.Kill() //nolint:errcheck // the worker may have exited
			}
		})
	}

	t.Run("ok", func(t *testing.T) {
		out, err := runMode(t.Context(), "ok", 5*time.Second)
		if err != nil {
			t.Fatalf("DetachAttach(ok): %v", err)
		}
		wantStop := "to stop: kill "
		if runtime.GOOS == "windows" {
			wantStop = "to stop: taskkill /PID "
		}
		if !strings.Contains(out, "entire stream: live: session test-1 (Claude)") || !strings.Contains(out, wantStop) {
			t.Fatalf("stdout = %q, want live link and %q", out, wantStop)
		}
		if !strings.Contains(out, "entire stream: streaming in the background (pid ") {
			t.Fatalf("stdout = %q, want streaming once acked", out)
		}
	})

	// A worker whose session the server hasn't acked yet keeps running and
	// retrying: the command returns at its ack timeout and says so, not
	// streaming.
	t.Run("unacked", func(t *testing.T) {
		out, err := runModeAck(t.Context(), "unacked", 5*time.Second, 300*time.Millisecond)
		killWorker(t, out)
		if err != nil {
			t.Fatalf("DetachAttach(unacked): %v", err)
		}
		if strings.Contains(out, "streaming in the background") || !strings.Contains(out, "still sending the session to Entire") {
			t.Fatalf("stdout = %q, want still sending, not streaming", out)
		}
		if !strings.Contains(out, "entire stream: live: session test-1 (Claude)") {
			t.Fatalf("stdout = %q, want the link first", out)
		}
	})

	// Any other line between ok and streaming is not the ack.
	t.Run("only the streaming line is the ack", func(t *testing.T) {
		out, err := runModeAck(t.Context(), "noise-then-ok", 5*time.Second, 300*time.Millisecond)
		killWorker(t, out)
		if err != nil {
			t.Fatalf("DetachAttach: %v", err)
		}
		if strings.Contains(out, "streaming in the background") {
			t.Fatalf("stdout = %q, want still sending", out)
		}
	})

	// Interrupted after the link, the command leaves the worker running
	// (the user has its link and stop command) and says it is still
	// sending; interrupted before, it kills it (the "cancel" case below).
	t.Run("cancel while waiting for the ack", func(t *testing.T) {
		t.Setenv("ENTIRE_TEST_DETACH_MODE", "unacked")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// Cancel as soon as the link is printed: the ack wait has begun.
		out := &cancelOnWrite{cancel: cancel, after: "entire stream: live:"}
		start := time.Now()
		err := DetachAttach(ctx, DetachAttachConfig{
			Bin:        os.Args[0],
			Args:       []string{"-test.run=^TestDetachAttachHelper$"},
			Out:        out,
			Timeout:    5 * time.Second,
			AckTimeout: 10 * time.Second,
		})
		killWorker(t, out.String())
		if err != nil {
			t.Fatalf("DetachAttach: %v, want nil after the link", err)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("took %v, want a prompt return on cancel", took)
		}
		if !strings.Contains(out.String(), "still sending the session to Entire") {
			t.Fatalf("stdout = %q, want still sending", out.String())
		}
		m := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out.String())
		p, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		if !processRunning(p) {
			t.Fatalf("worker %d is gone, want it left running", p)
		}
	})

	t.Run("died with a reason before the ack", func(t *testing.T) {
		_, err := runMode(t.Context(), "died-with-error", 5*time.Second)
		if err == nil || !strings.Contains(err.Error(), "stopped before Entire had the session: the server refused the session") {
			t.Fatalf("err = %v, want the worker's reason", err)
		}
	})

	t.Run("died before the ack", func(t *testing.T) {
		out, err := runMode(t.Context(), "died", 5*time.Second)
		if err == nil || !strings.Contains(err.Error(), "stopped before Entire had the session") {
			t.Fatalf("err = %v, want stopped before Entire had the session", err)
		}
		if strings.Contains(out, "streaming in the background") {
			t.Fatalf("stdout = %q, want no streaming", out)
		}
	})

	t.Run("error", func(t *testing.T) {
		_, err := runMode(t.Context(), "error", 5*time.Second)
		if err == nil || !strings.Contains(err.Error(), "session already locked") {
			t.Fatalf("err = %v, want session already locked", err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		_, err := runMode(t.Context(), "hang", 150*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "did not start within") {
			t.Fatalf("err = %v, want timeout error", err)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		_, err := runMode(ctx, "hang", 5*time.Second)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("unexpected", func(t *testing.T) {
		_, err := runMode(t.Context(), "unexpected", 5*time.Second)
		if err == nil || !strings.Contains(err.Error(), "unexpected response") {
			t.Fatalf("err = %v, want unexpected response", err)
		}
	})
}

// cancelOnWrite is an Out that calls cancel once what was written contains
// after.
type cancelOnWrite struct {
	bytes.Buffer

	cancel func()
	after  string
}

func (w *cancelOnWrite) Write(p []byte) (int, error) {
	n, err := w.Buffer.Write(p)
	if strings.Contains(w.String(), w.after) {
		w.cancel()
	}
	return n, err
}
