package agentrun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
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
			Bin:     os.Args[0],
			Args:    []string{"-test.run=^TestDetachAttachHelper$"},
			Ref:     "claude:test-1",
			Out:     &out,
			Timeout: timeout,
		})
		return out.String(), err
	}

	t.Run("ok", func(t *testing.T) {
		out, err := runMode(t.Context(), "ok", 5*time.Second)
		if err != nil {
			t.Fatalf("DetachAttach(ok): %v", err)
		}
		// The same stop command on every system: no pid to get wrong.
		wantStop := "to stop: entire stream stop claude:test-1"
		if !strings.Contains(out, "entire stream: live: session test-1 (Claude)") || !strings.Contains(out, wantStop) {
			t.Fatalf("stdout = %q, want live link and %q", out, wantStop)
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
