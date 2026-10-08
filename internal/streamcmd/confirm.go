package streamcmd

import (
	"bufio"
	"context"
	"errors"
	"io"
)

func confirm(ctx context.Context, in io.Reader) (string, error) {
	type reply struct {
		text string
		err  error
	}
	replies := make(chan reply, 1)
	go func() {
		text, err := bufio.NewReader(io.LimitReader(in, 1024)).ReadString('\n')
		replies <- reply{text, err}
	}()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case result := <-replies:
		if result.err != nil {
			return "", errors.New("hook installation was not confirmed")
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return result.text, nil
	}
}
