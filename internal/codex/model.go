package codex

import (
	"bytes"
	"encoding/json"
)

// lineModel is the model a log line names, or "": a model line's model
// (the log's read-back keeps the last, so a rerun doesn't log it again).
// The prefix check is exact because op is the first key json.Marshal
// writes for a logEntry.
func lineModel(line []byte) string {
	if !bytes.HasPrefix(line, []byte(`{"op":"model"`)) {
		return ""
	}
	var e logEntry
	if json.Unmarshal(line, &e) != nil || e.Op != opModel {
		return ""
	}
	return e.Model
}
