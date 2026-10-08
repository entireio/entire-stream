package stream

import (
	"context"
	"errors"
	"os"
)

// RunScreen runs a stream with the status screen. (T7; plain output until then.)
func RunScreen(ctx context.Context, opts Options) error {
	return Run(ctx, opts, PlainOutput(os.Stdout))
}

// Pick shows the session picker. (T7.)
func Pick(_ context.Context) (Ref, bool, error) {
	return Ref{}, false, errors.New("the picker is not implemented yet; pass <provider>:<session-id> (see `entire session stream list`)")
}
