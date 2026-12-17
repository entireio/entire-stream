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
	runMode := func(ctx context.Context, mode string, timeout time.Duration) (string, error) {
		t.Setenv("ENTIRE_TEST_DETACH_MODE", mode)
		var out bytes.Buffer
		err := DetachAttach(ctx, DetachAttachConfig{
			Bin:        os.Args[0],
			Args:       []string{"-test.run=^TestDetachAttachHelper$"},
			Out:        &out,
			Timeout:    timeout,
			AckTimeout: 300 * time.Millisecond,
		})
		return out.String(), err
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
		out, err := runMode(t.Context(), "unacked", 5*time.Second)
		if err != nil {
			t.Fatalf("DetachAttach(unacked): %v", err)
		}
		pid := regexp.MustCompile(`pid ([0-9]+)`).FindStringSubmatch(out)
		if pid == nil {
			t.Fatalf("stdout = %q, want a pid", out)
		}
		if p, err := strconv.Atoi(pid[1]); err == nil {
			t.Cleanup(func() {
				if proc, err := os.FindProcess(p); err == nil {
					_ = proc.Kill() //nolint:errcheck // the worker may have exited
				}
			})
		}
		if strings.Contains(out, "streaming in the background") || !strings.Contains(out, "still sending the session to Entire") {
			t.Fatalf("stdout = %q, want still sending, not streaming", out)
		}
		if !strings.Contains(out, "entire stream: live: session test-1 (Claude)") {
			t.Fatalf("stdout = %q, want the link first", out)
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
