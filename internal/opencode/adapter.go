package opencode

import (
	"bytes"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// adapter reads a session log: message snapshots go to the CLI's OpenCode
// adapter, and a drop line drops its message there (the snapshot after it,
// if the message comes back, restores it). Fed from line 1, it gives the
// same records every time.
type adapter struct{ inner *transcript.OpenCodeAdapter }

func newAdapter() *adapter { return &adapter{inner: transcript.NewOpenCodeAdapter()} }

// NewAdapter returns the adapter that reads a session log, for a tool that
// replays one (stream-replay).
func NewAdapter() sessionsource.Adapter { return newAdapter() }

// Feed reads complete lines (sessionsource feeds one at a time).
func (a *adapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for len(chunk) > 0 {
		line := chunk
		if i := bytes.IndexByte(chunk, '\n'); i >= 0 {
			line = chunk[:i+1]
		}
		chunk = chunk[len(line):]
		if id, ok := dropped(line); ok {
			out = append(out, a.inner.Drop(id)...)
			continue
		}
		out = append(out, a.inner.Feed(line)...)
	}
	return out
}
