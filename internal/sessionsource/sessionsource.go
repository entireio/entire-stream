// Package sessionsource turns one agent transcript into a deterministic
// livestream event sequence, using the CLI's transcript adapters. It reads
// complete lines, feeds them to the adapter the agent layer chose, and opens
// the session's stream. It knows nothing about which agent wrote the
// transcript, how changes are noticed, or HTTP.
package sessionsource

import (
	"context"
	"errors"
	"os"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// errNotImplemented marks the phase-0 skeleton.
var errNotImplemented = errors.New("sessionsource: not implemented")

// Adapter turns transcript bytes into records. The CLI's adapters
// (transcript.NewClaudeAdapter and friends) satisfy it.
type Adapter interface {
	Feed(chunk []byte) []transcript.Record
}

// Transcript is what an agent layer hands over: which session, how to read
// its transcript, and with which adapter.
type Transcript struct {
	SessionID string
	// Agent is the agent's name in session.open, e.g. "Claude Code".
	Agent string
	// CWD is session.open's cwd: the checkout root.
	CWD string
	// NewAdapter returns a fresh adapter. Replaying from line 1 needs a new
	// one, because adapter keys are stable only when fed from the start.
	NewAdapter func() Adapter
	// Open opens the transcript read-only, positioned at its start.
	Open func() (*os.File, error)
	// Parent is set for a subagent's transcript.
	Parent *ParentLink
}

// ParentLink ties a subagent session to its parent.
type ParentLink struct {
	SessionID string
}

// Session is a started transcript stream, driven by the agent layer.
type Session interface {
	// Changed reports that the transcript may have new content.
	Changed()
	// Ended reports that the agent session ended: the stream is closed.
	Ended(reason string)
	// Flush sends what the transcript has now and waits for the acks.
	Flush(ctx context.Context) error
	// Stop stops reading and sending; the stream stays open for a resume.
	Stop()
}

// Options configures a Starter.
type Options struct {
	// CLIVersion is session.open's cliVersion: the entire-stream version.
	CLIVersion string
}

// Starter starts sessions on a livestream client.
type Starter struct {
	client *livestream.Client
	opts   Options
}

// NewStarter returns a Starter that opens streams on c.
func NewStarter(c *livestream.Client, opts Options) *Starter {
	return &Starter{client: c, opts: opts}
}

// Start begins streaming t.
func (s *Starter) Start(_ context.Context, _ Transcript) (Session, error) {
	return nil, errNotImplemented
}
