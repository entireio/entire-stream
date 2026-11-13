package agentrun

import (
	"context"
	"io"

	"github.com/entireio/entire-stream/internal/selfupdate"
)

// SelfUpdate starts a released build's background upgrade (temporary, for
// testers: see selfupdate), before a command that launches or attaches to
// an agent. It returns at once and never fails the run.
func SelfUpdate(ctx context.Context, errout io.Writer) {
	selfupdate.Start(ctx, version, errout)
}
