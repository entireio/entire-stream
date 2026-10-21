// Package claude finds opted-in Claude Code sessions of one checkout and
// notices when their transcripts change, through Claude's hooks and native
// file notifications. It hands each transcript, with the CLI's Claude adapter,
// to sessionsource. It knows nothing about the stream protocol or HTTP
// clients.
package claude

import (
	"context"
	"errors"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// errNotImplemented marks the phase-0 skeleton.
var errNotImplemented = errors.New("claude: not implemented")

// Config configures Run.
type Config struct {
	Repo       string       // checkout root
	ClaudeHome string       // Claude's config directory (~/.claude)
	Report     func(string) // user-visible status lines; nil discards them
}

// Run streams the checkout's opted-in Claude sessions until ctx ends.
func Run(_ context.Context, _ Config, _ *sessionsource.Starter) error {
	return errNotImplemented
}
