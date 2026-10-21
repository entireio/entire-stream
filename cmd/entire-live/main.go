// Command entire-live is the Entire external command `entire live`: it
// streams Claude Code sessions to entire-api's live sessions
// (internal/livecmd). It is separate from the ACP prototype's entire-stream.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/entireio/entire-stream/internal/livecmd"
)

func main() {
	interactive := false
	if info, err := os.Stdin.Stat(); err == nil {
		interactive = info.Mode()&os.ModeCharDevice != 0
		if null, err := os.Stat(os.DevNull); err == nil && os.SameFile(info, null) {
			interactive = false
		}
	}
	if err := livecmd.Run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr, interactive); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		var exit *livecmd.ExitCodeError
		if errors.As(err, &exit) {
			os.Exit(exit.Code) // claude's own exit code; claude printed its errors
		}
		fmt.Fprintln(os.Stderr, "entire-live:", err)
		os.Exit(1)
	}
}
