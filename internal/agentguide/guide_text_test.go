package agentguide

import (
	"strings"
	"testing"
)

// The guide and the block tell agents to compare a session's intent, what
// its agent is working on now, and its first prompt only without one.
func TestGuideComparesIntent(t *testing.T) {
	for name, text := range map[string]string{"guide": Guide, "block": block} {
		if !strings.Contains(text, "intent") || !strings.Contains(text, "firstPrompt") {
			t.Errorf("%s does not name both intent and firstPrompt:\n%s", name, text)
		}
	}
	for _, want := range []string{
		"else its first prompt",  // the table line
		"session_intent",         // intent needs the teammate's setting
		"intent or first prompt", // self-detection without "self"
		"intents, first prompts", // what they list is data
	} {
		if !strings.Contains(Guide, want) {
			t.Errorf("guide lacks %q:\n%s", want, Guide)
		}
	}
}
