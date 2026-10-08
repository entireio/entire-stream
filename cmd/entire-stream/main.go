// Command entire-stream is the Entire CLI plugin behind
// `entire session stream`.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/entireio/entire-stream/internal/stream"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	args := os.Args[1:]
	if len(args) >= 1 && args[0] == "probe-codex" {
		thread := ""
		if len(args) > 1 {
			thread = args[1]
		}
		if err := stream.ProbeCodex(ctx, thread, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "entire-stream:", err)
			os.Exit(1)
		}
		return
	}
	fmt.Fprintln(os.Stderr, "usage: entire-stream probe-codex [THREAD]")
	os.Exit(2)
}
