package streamcmd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
)

// confirm reads synchronously: an arbitrary caller-owned io.Reader cannot be
// interrupted by context cancellation. Check cancellation before and after the
// read, but never abandon a goroutine blocked on input. The CLI retains normal
// OS interrupt handling during consent, so Ctrl-C exits without waiting for a
// newline. Graceful signal handling starts only when the observer starts.
func confirm(ctx context.Context, in io.Reader) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("confirm hook installation: %w", err)
	}
	text, readErr := bufio.NewReader(io.LimitReader(in, 1024)).ReadString('\n')
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("confirm hook installation: %w", err)
	}
	if readErr != nil {
		return "", errors.New("hook installation was not confirmed")
	}
	return text, nil
}
