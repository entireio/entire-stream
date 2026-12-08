package agentguide

import (
	"strings"
	"testing"
)

// The guide and the block tell agents to compare a session's intent, what
// its agent is working on now, and its first prompt only without one. The
// test pins the sentences that set that order, so a guide that reversed it
// (compare the first prompt, ignore the intent) fails.
func TestGuideComparesIntent(t *testing.T) {
	for name, tt := range map[string]struct{ text, want string }{
		"guide order":   {Guide, "Compare the intent, or the first prompt when there is none."},
		"guide table":   {Guide, "TASK: the session's intent, else its first prompt"},
		"guide setting": {Guide, `"session_intent": true`},
		"guide self":    {Guide, "with this task as its intent or first prompt"},
		"guide data":    {Guide, "intents, first prompts"},
		"block order":   {block, "session's intent (else its firstPrompt) looks like the same or a related"},
	} {
		if !strings.Contains(oneLine(tt.text), tt.want) {
			t.Errorf("%s: text lacks %q:\n%s", name, tt.want, tt.text)
		}
	}
}

// oneLine joins text's lines and runs of space, so a sentence wrapped across
// lines matches.
func oneLine(text string) string {
	return strings.Join(strings.Fields(text), " ")
}
