package pi

import (
	"bytes"
	"encoding/json"
)

// lineModel is the model a Pi transcript line names, or ""
// (sessionsource.Transcript.Model): an assistant message's model, or a
// model_change entry's (/model).
func lineModel(line []byte) string {
	if !bytes.Contains(line, []byte(`"model`)) {
		return ""
	}
	var l struct {
		Type    string `json:"type"`
		ModelID string `json:"modelId"`
		Message struct {
			Role  string `json:"role"`
			Model string `json:"model"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &l) != nil {
		return ""
	}
	switch {
	case l.Type == "model_change":
		return l.ModelID
	case l.Type == "message" && l.Message.Role == "assistant":
		return l.Message.Model
	}
	return ""
}
