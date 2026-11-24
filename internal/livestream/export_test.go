package livestream

import (
	"context"
	"time"
)

// SetSaveEvery changes how often, at most, c writes a session's state file
// for an ack (saveEvery).
func SetSaveEvery(c *Client, d time.Duration) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.saveEvery = d
}

// SetSaveBytes changes how many acked event bytes make c write a session's
// state file at once (saveBytes).
func SetSaveBytes(c *Client, n int64) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.saveBytes = n
}

// StateWrites is how many state files c has written.
func StateWrites(c *Client) int {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return c.state.writes
}

// Fatal is why c stopped for good (ErrUnauthorized), or nil while it runs.
func Fatal(c *Client) error { return context.Cause(c.ctx) }
