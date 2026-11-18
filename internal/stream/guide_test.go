package stream

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
)

// agent-guide prints the guide and writes nothing.
func TestAgentGuidePrintsTheGuide(t *testing.T) {
	t.Parallel()
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{agentGuideCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatal(err)
	}
	if out.String() != agentguide.Guide || errout.Len() != 0 {
		t.Errorf("agent-guide = %q (stderr %q), want the guide", out.String(), errout.String())
	}
}

// init-agents works from any folder of the checkout, at its root; a second
// run changes nothing; --remove takes it out.
func TestInitAgentsInACheckout(t *testing.T) {
	repo := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	sub := filepath.Join(repo, "src", "pkg")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(sub)
	run := func(args ...string) string {
		t.Helper()
		var out, errout bytes.Buffer
		if err := Run(t.Context(), args, strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("%q: %v\n%s", args, err, errout.String())
		}
		return out.String()
	}
	if got, want := run(initAgentsCmd), "created .entire/stream-guide.md\ncreated AGENTS.md\ncreated CLAUDE.md\n"; got != want {
		t.Errorf("init-agents printed %q, want %q", got, want)
	}
	for _, name := range []string{"AGENTS.md", "CLAUDE.md", agentguide.GuideFile} {
		if _, err := os.Stat(filepath.Join(repo, name)); err != nil {
			t.Errorf("%s not at the checkout's root: %v", name, err)
		}
	}
	if got := run(initAgentsCmd); !strings.HasPrefix(got, "nothing to change") {
		t.Errorf("second init-agents printed %q", got)
	}
	if got := run(initAgentsCmd, "--remove"); !strings.Contains(got, "deleted .entire/stream-guide.md") {
		t.Errorf("init-agents --remove printed %q", got)
	}
	if _, err := os.Stat(filepath.Join(repo, "AGENTS.md")); !os.IsNotExist(err) {
		t.Errorf("AGENTS.md left after --remove: %v", err)
	}
}
