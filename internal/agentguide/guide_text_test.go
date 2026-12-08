package agentguide

import (
	"strings"
	"testing"
)

// The guide and the block tell agents to compare a session's intent, what
// its agent is working on now, and its first prompt too, which may be
// broader. The test pins the sentences that say so, so a guide that dropped
// either field (compare only one, ignore the other) fails.
func TestGuideComparesIntent(t *testing.T) {
	for name, tt := range map[string]struct{ text, want string }{
		"guide order":       {Guide, "Compare both with your task: the intent first, since it is current, and the first prompt too, which may be broader than the intent."},
		"guide table":       {Guide, "TASK: the session's intent, else its first prompt"},
		"guide setting":     {Guide, `"session_intent": true`},
		"guide self":        {Guide, "with this task as its intent or first prompt"},
		"guide data":        {Guide, "intents, first prompts"},
		"block order":       {block, "session's intent (what it does now) or firstPrompt looks like the same or a related issue"},
		"guide setting cmd": {Guide, "entire stream init-agents --intent sets it"},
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
