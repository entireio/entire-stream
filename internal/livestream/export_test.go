package livestream

import "time"

// SetSaveEvery changes how often, at most, c writes a session's state file
// for an ack (saveEvery).
func SetSaveEvery(c *Client, d time.Duration) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.saveEvery = d
}

// StateWrites is how many state files c has written.
func StateWrites(c *Client) int {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return c.state.writes
}
