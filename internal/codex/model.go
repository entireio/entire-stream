package codex

import (
	"bytes"
	"encoding/json"
)

// lineModel is the model a log line names, or "" (sessionsource's
// Transcript.Model): a model line's model.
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
