// Command entire-stream is the Entire external command `entire stream`: it
// streams Claude Code, Pi, Droid and Cursor sessions to entire-api's live
// sessions (internal/stream).
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/entireio/entire-stream/internal/stream"
)

func main() {
	if err := stream.Run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		var exit *stream.ExitCodeError
		if errors.As(err, &exit) {
			os.Exit(exit.Code) // the agent's own exit code; the agent printed its errors
		}
		fmt.Fprintln(os.Stderr, err) // unprefixed: `entire stream` is plainly what failed
		os.Exit(1)
	}
}
