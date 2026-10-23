package claude

import (
	"bytes"
	"encoding/json"
)

// syntheticModel is the model Claude writes on messages it made up itself
// (errors, interruptions), not a model that ran.
const syntheticModel = "<synthetic>"

// lineModel is the model an assistant line of a Claude transcript names, or
// "" (sessionsource.Transcript.Model). Lines that can't name one are not
// decoded.
func lineModel(line []byte) string {
	if !bytes.Contains(line, []byte(`"model"`)) {
		return ""
	}
	var l struct {
		Type    string `json:"type"`
		Message struct {
			Model string `json:"model"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &l) != nil || l.Type != "assistant" || l.Message.Model == syntheticModel {
		return ""
	}
	return l.Message.Model
}
