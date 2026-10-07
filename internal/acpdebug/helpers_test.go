package acpdebug

import "encoding/json"

// Test-only conveniences over the production APIs.

// observe is observeForward without the forwarding targets.
func (t *tracker) observe(c call, m message, raw []byte, sessID string) events {
	ev, _ := t.observeForward(c, m, raw, sessID)
	return ev
}

// history returns the stored session/update messages for replay.
func (t *tracker) history(sessID string) [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.sessions[sessID]; ok {
		out := make([][]byte, len(s.history))
		for i, e := range s.history {
			out[i] = e.raw
		}
		return out
	}
	return nil
}

// abbreviateJSON is displayJSON with shortening on, as the pretty log uses it.
func abbreviateJSON(raw json.RawMessage) (json.RawMessage, int) {
	return displayJSON(raw, true)
}
