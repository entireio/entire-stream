package stream

import (
	"runtime"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
)

// The command lines of the agents' processes, as ps shows them.
func TestRunsAgent(t *testing.T) {
	t.Parallel()
	for cmd, want := range map[string]map[string]bool{
		"/opt/homebrew/Caskroom/codex/0.172.0/bin/codex app-server": {agentguide.Codex: true, agentguide.Claude: false},
		"codex exec -m x": {agentguide.Codex: true},
		"/Users/u/.local/share/claude/versions/2.1.332 -p hi": {agentguide.Claude: true, agentguide.Codex: false},
		"node /usr/local/bin/claude --resume":                 {agentguide.Claude: true},
		"tmux new-session -d codex":                           {agentguide.Codex: false},
		"/bin/zsh -c echo claude":                             {agentguide.Claude: false},
	} {
		for agent, w := range want {
			if got := runsAgent(cmd, agent); got != w {
				t.Errorf("runsAgent(%q, %s) = %v, want %v", cmd, agent, got, w)
			}
		}
	}
}

// This test's own process has no agent above it (unless the tests run
// under one: then that is what it finds). On Windows the ancestors aren't
// walked: every agent is trusted.
func TestAgentAncestorWalks(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows trusts the parent ID without walking the ancestors")
	}
	if defaultAgentAncestors(t.Context(), "no-such-agent-xyz")["no-such-agent-xyz"] {
		t.Error("found an agent that isn't running")
	}
}

// When ps can't run (Codex's macOS sandbox), every agent is taken as an
// ancestor: the parent ID is trusted rather than the check failing closed.
func TestAgentAncestorsTrustWithoutPs(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	found := defaultAgentAncestors(t.Context(), agentguide.Codex, agentguide.Claude)
	if !found[agentguide.Codex] || !found[agentguide.Claude] {
		t.Errorf("without ps: %v, want both trusted", found)
	}
}
