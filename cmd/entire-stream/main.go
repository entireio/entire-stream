// Command entire-stream is a standalone Entire external command for observing
// ordinary Claude Code sessions through local hooks and transcript tailing.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/entireio/entire-stream/internal/streamcmd"
)

func main() {
	interactive := false
	if info, err := os.Stdin.Stat(); err == nil {
		interactive = info.Mode()&os.ModeCharDevice != 0
		if null, err := os.Stat(os.DevNull); err == nil && os.SameFile(info, null) {
			interactive = false
		}
	}
	if err := streamcmd.Run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr, interactive); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		// 'entire stream claude': exit as the agent did, without a message.
		var exit interface{ ExitCode() int }
		if errors.As(err, &exit) {
			os.Exit(exit.ExitCode())
		}
		fmt.Fprintln(os.Stderr, "entire-stream:", err)
		os.Exit(1)
	}
}
