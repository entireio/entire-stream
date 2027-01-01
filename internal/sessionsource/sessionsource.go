// Package sessionsource turns one agent transcript into a deterministic
// livestream event sequence, using the CLI's transcript adapters. It reads
// complete lines, feeds them to the adapter the agent layer chose, and opens
// the session's stream. It knows nothing about which agent wrote the
// transcript, how changes are noticed, or HTTP.
package sessionsource

import (
	"context"
	"fmt"
	"os"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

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
	// ParentSessionID is the parent session of a subagent's transcript;
	// empty for a root session.
	ParentSessionID string
	// Subagents names the subagents this transcript's tool calls launch,
	// for its subagent.spawned events; nil sends none.
	Subagents *SubagentNaming
	// Edits names the agent's edit tools and the directories their paths
	// are resolved against, for its files.edited events; nil sends none.
	Edits *EditNaming
	// RewritesInPlace is set for an agent that rewrites its transcript in
	// place (Factory Droid, Cursor): a change to what was read is replayed
	// from line 1 and carries on when the events produced are the same.
	// Without it the transcript is append-only, and a shrink or a
	// replacement starts a new stream.
	RewritesInPlace bool
	// Unfinished reports whether the agent may still rewrite line while it is
	// the transcript's last (Grok 2 adds to a step's line until its tools
	// finish). Such a line is read once another follows it or the session
	// ended; sent sooner, its rewrite would start a new stream. Nil reads
	// every line at once. Used only with RewritesInPlace.
	Unfinished func(line []byte) bool
	// FormatTag sets this transcript's stream format apart: non-empty, it is
	// appended to the format as "+<tag>". An agent with two sources of one
	// session whose event sequences differ tags each, so neither resumes the
	// other's stream: switching sources starts a new stream from seq 1 (Codex
	// tags its rollout's, so a stream an earlier build recorded from Codex's
	// app-server starts again). Empty keeps the format.
	FormatTag string
	// Optional prior parser, only for an open stream with this exact old tag.
	// The CLI library, source version and redaction fingerprint must still match.
	PreviousFormatTag  string
	NewPreviousAdapter func() Adapter
	// NeverReplaced is set for an agent that writes its transcript only in
	// place (appends, or truncates and rewrites it: Pi), never replacing it
	// with another file (a rename over it, a delete and create). On Windows
	// its transcript then stays open between reads, as it does elsewhere;
	// otherwise it is closed at each end of file, so that the agent's
	// rename over it isn't refused, and reopened at the next read. Set
	// wrongly, it breaks the agent: a rename over the held transcript fails
	// on Windows (EPERM in Node) and the stream reads on in the old file.
	NeverReplaced bool
}

// Session is a started transcript stream, driven by the agent layer.
type Session interface {
	// Changed reports that the transcript may have new content.
	Changed()
	// Ended reports that the agent session ended: the stream is closed
	// (session.close, reason "ended").
	Ended()
	// Flush sends what the transcript has now and waits for the acks.
	Flush(ctx context.Context) error
	// Stop stops reading and sending; the stream stays open for a resume.
	Stop()
}

// Options configures a Starter.
type Options struct {
	// CLIVersion is session.open's cliVersion: the installed entire CLI's version.
	CLIVersion string
	// StreamVersion is session.open's streamVersion: the version of the
	// entire-stream build streaming the session; empty leaves it out.
	StreamVersion string
	// Report gets one line per transcript line too long to stream (over 64
	// MiB), the first time it is skipped; nil discards them. The line names
	// the session but not the agent, for the caller to prefix.
	Report func(string)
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

// Start begins streaming t: it opens (or resumes) the session's stream on the
// client, which reads t's events from then on. The caller reports changes
// and the end of the session on the returned Session.
func (s *Starter) Start(ctx context.Context, t Transcript) (Session, error) {
	src, err := newSource(t, s.opts)
	if err != nil {
		return nil, err
	}
	// The client doesn't cut ResetTo short when ctx ends; the source's wait
	// for a transcript it can't open gives up then.
	stop := context.AfterFunc(ctx, src.abort)
	stream, err := s.client.Open(ctx, t.SessionID, src)
	if !stop() && err == nil {
		// ctx ended while the stream opened: the source no longer waits for
		// its transcript, so the stream isn't started.
		stream.Stop()
		err = context.Cause(ctx)
	}
	if err != nil {
		src.close()
		return nil, fmt.Errorf("sessionsource: opening the stream of session %s: %w", t.SessionID, err)
	}
	return &session{src: src, stream: stream}, nil
}

// session connects the agent layer's signals to the source and the stream.
type session struct {
	src    *source
	stream *livestream.Stream
}

func (s *session) Changed() { s.src.Changed() }

// Done is closed once the session's stream ended: its session.close acked,
// a refusal or source error (e.g. ErrTranscriptGone) stopped it, or Stop.
// Flush then returns why (nil, the error, or livestream.ErrStopped).
func (s *session) Done() <-chan struct{} { return s.stream.Done() }
func (s *session) Ended()                { s.src.Ended() }

func (s *session) Flush(ctx context.Context) error {
	if err := s.stream.Flush(ctx); err != nil {
		return fmt.Errorf("sessionsource: flushing session %s: %w", s.src.t.SessionID, err)
	}
	return nil
}

// Stop aborts the source first: the stream's Stop waits for its loop, which
// may be waiting in ResetTo for the transcript to open.
func (s *session) Stop() {
	s.src.abort()
	s.stream.Stop()
	s.src.close()
}
