// Command entire-stream is a standalone Entire external command for observing
// ordinary Claude Code sessions through local hooks and transcript tailing.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/entireio/entire-stream/internal/streamcmd"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	interactive := false
	if info, err := os.Stdin.Stat(); err == nil {
		interactive = info.Mode()&os.ModeCharDevice != 0
		if null, err := os.Stat(os.DevNull); err == nil && os.SameFile(info, null) {
			interactive = false
		}
	}
	if err := streamcmd.Run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, interactive); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		fmt.Fprintln(os.Stderr, "entire-stream:", err)
		os.Exit(1)
	}
}
