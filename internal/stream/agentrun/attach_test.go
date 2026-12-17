package agentrun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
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
		wantStop := "to stop: kill "
		if runtime.GOOS == "windows" {
			wantStop = "to stop: taskkill /PID "
		}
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

func TestAttachJoinsFailedPeer(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"follow", "bridge", "both"} {
		t.Run(first, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			follow, bridge := make(chan error, 1), make(chan error, 1)
			failure := errors.New("peer failed")
			if first != "bridge" {
				follow <- failure
			} else {
				go func() { <-ctx.Done(); follow <- ctx.Err() }()
			}
			if first != "follow" {
				bridge <- failure
			} else {
				go func() { <-ctx.Done(); bridge <- nil }()
			}
			err := waitForAttach(ctx, cancel, nil, follow, bridge, nil, nil)
			if !errors.Is(err, failure) || ctx.Err() != context.Canceled || len(follow)+len(bridge) != 0 {
				t.Fatalf("did not cancel and join both peers: %v, %v", err, ctx.Err())
			}
		})
	}
}

func TestAttachInterruptDuringFinalFlush(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	follow, bridge := make(chan error), make(chan error)
	signals := make(chan os.Signal)
	end := make(chan struct{})
	close(end)
	go func() {
		bridge <- nil
		select {
		case signals <- os.Interrupt:
		case <-ctx.Done():
		}
		<-ctx.Done()
		follow <- ctx.Err()
	}()
	if err := waitForAttach(ctx, cancel, signals, follow, bridge, end, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupt did not cancel final flush: %v", err)
	}
}
