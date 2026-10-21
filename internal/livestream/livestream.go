// Package livestream speaks entire-api's live-session ingest: it numbers the
// events of each stream, buffers and POSTs them, follows the server's acks,
// retries, and keeps a thin stream state on disk so a stream resumes after a
// restart. It knows nothing about agents or transcripts: events come from a
// Source that can produce them again from any sequence number.
package livestream

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// errNotImplemented marks the phase-0 skeleton.
var errNotImplemented = errors.New("livestream: not implemented")

// Event is one stream event before it is numbered. The client assigns seq.
type Event struct {
	Kind string // "session.open", "records", "session.close"
	Turn int    // 0 = no turn
	TS   time.Time
	Body json.RawMessage
}

// Source is a deterministic event sequence: for the same input, event N is
// always the same content, so the client can resend from any seq by seeking.
type Source interface {
	// ResetTo positions the source so that the next event Next returns is seq
	// (1-based).
	ResetTo(seq int64) error
	// Next returns the next available event; ok is false when nothing new is
	// available yet.
	Next() (e Event, ok bool, err error)
	// Ready is signalled when Next may return more events.
	Ready() <-chan struct{}
}

// Credentials provides the bearer token and the repo's API target.
type Credentials interface {
	Token(ctx context.Context) (string, error)
	Target(ctx context.Context) (apiURL, repoID string, err error)
	// RefreshToken drops the cached token (after a 401).
	RefreshToken(ctx context.Context) error
	// RefreshTarget drops the cached target (after a 409 wrong_cell).
	RefreshTarget(ctx context.Context) error
}

// Config configures a Client.
type Config struct {
	Credentials Credentials
	StatePath   string       // stream state file, e.g. <checkout>/.entire/tmp/streaming.json
	Report      func(string) // user-visible status lines; nil discards them
}

// Client carries every stream of one process over one connection.
type Client struct {
	cfg Config
}

// NewClient returns a client for cfg.
func NewClient(cfg Config) *Client {
	return &Client{cfg: cfg}
}

// Open starts (or resumes) the stream of sessionID, reading events from src.
func (c *Client) Open(_ context.Context, _ string, _ Source) (*Stream, error) {
	return nil, errNotImplemented
}

// Stream is one session's stream.
type Stream struct{}

// Close ends the stream with session.close: the agent session really ended.
func (s *Stream) Close(_ string) {}

// Stop stops sending and leaves the stream open, so a later run resumes it.
func (s *Stream) Stop() {}

// Status is a stream's delivery state.
type Status struct {
	Sent    int64 // last seq sent
	Acked   int64 // last seq acked by the server
	Pending int   // events buffered, not yet acked
	Err     error // last error, nil when healthy
}

// Status reports the stream's delivery state.
func (s *Stream) Status() Status { return Status{} }
