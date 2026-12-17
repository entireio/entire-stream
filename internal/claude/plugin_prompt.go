package claude

import (
	"bytes"
	"encoding/json"
	"github.com/entireio/cli/transcript"
)

// pluginPromptEntry is what unwrapPluginPrompt reads of a Claude user entry
// created by a plugin's $.prompt.submit call.
type pluginPromptEntry struct {
	Type    string `json:"type"`
	Message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"message"`
	Origin struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
	} `json:"origin"`
	PluginPrompt struct {
		Name string `json:"name"`
		Text string `json:"text"`
	} `json:"pluginPrompt"`
}

// unwrapPluginPrompt replaces Claude Code's synthetic plugin-prompt wrapper
// ("The entire-stream plugin sent a message: ...\n\nThis is how Claude Code
// surfaces a prompt...") with the raw prompt text from pluginPrompt.text, only
// for prompts submitted by the entire-stream plugin.
func unwrapPluginPrompt(line []byte) []byte {
	if !bytes.Contains(line, pluginPromptMarker) {
		return line
	}
	var e pluginPromptEntry
	if json.Unmarshal(line, &e) != nil ||
		e.Type != transcript.TypeUser || e.Message.Role != transcript.TypeUser || e.Message.Content == "" ||
		e.Origin.Kind != "plugin" ||
		e.Origin.Name != "entire-stream" ||
		e.PluginPrompt.Name != "entire-stream" ||
		e.PluginPrompt.Text == "" {
		return line
	}
	var raw map[string]json.RawMessage
	if json.Unmarshal(line, &raw) != nil {
		return line
	}
	var msg map[string]json.RawMessage
	if json.Unmarshal(raw["message"], &msg) != nil || msg == nil {
		return line
	}
	content, err := json.Marshal(e.PluginPrompt.Text)
	if err != nil {
		return line
	}
	msg["content"] = content
	msgRaw, err := json.Marshal(msg)
	if err != nil {
		return line
	}
	raw["message"] = msgRaw
	b, err := json.Marshal(raw)
	if err != nil {
		return line
	}
	if bytes.HasSuffix(line, []byte("\n")) {
		b = append(b, '\n')
	}
	return b
}
