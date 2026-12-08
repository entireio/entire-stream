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
	// --pi adds the Pi extension at the checkout's root; --remove alone
	// takes it out with the rest.
	if got := run(initAgentsCmd, "--pi"); !strings.Contains(got, "created "+agentguide.PiExtensionFile) {
		t.Errorf("init-agents --pi printed %q", got)
	}
	if got := run(initAgentsCmd, "--remove"); !strings.Contains(got, "deleted "+agentguide.PiExtensionFile) {
		t.Errorf("init-agents --remove printed %q", got)
	}
	if _, err := os.Stat(filepath.Join(repo, ".pi")); !os.IsNotExist(err) {
		t.Errorf(".pi left after --remove: %v", err)
	}
}

// With core.symlinks=false (Git for Windows' default) git checks a
// committed CLAUDE.md -> AGENTS.md link out as a regular file holding
// "AGENTS.md": init-agents reads git's index, leaves that file alone and
// puts the block in AGENTS.md, so git still sees the link unchanged.
func TestInitAgentsKeepsALinkCheckedOutAsAFile(t *testing.T) {
	repo := t.TempDir()
	gitIn := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo, "-c", "user.email=t@t", "-c", "user.name=t"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %q: %v\n%s", args, err, out)
		}
		return string(out)
	}
	gitIn("init", "-q")
	if err := os.WriteFile(filepath.Join(repo, "AGENTS.md"), []byte("# Shared\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("AGENTS.md", filepath.Join(repo, "CLAUDE.md")); err != nil {
		t.Skip("no symlinks here:", err)
	}
	gitIn("add", "-A")
	gitIn("commit", "-qm", "init")
	gitIn("config", "core.symlinks", "false")
	if err := os.Remove(filepath.Join(repo, "CLAUDE.md")); err != nil {
		t.Fatal(err)
	}
	gitIn("checkout", "--", "CLAUDE.md") // now a regular file holding "AGENTS.md"
	if info, err := os.Lstat(filepath.Join(repo, "CLAUDE.md")); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("CLAUDE.md isn't checked out as a regular file: %v", err)
	}
	t.Chdir(repo)
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{initAgentsCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("init-agents: %v\n%s", err, errout.String())
	}
	if status := gitIn("status", "--porcelain", "--", "CLAUDE.md"); status != "" {
		t.Errorf("git sees CLAUDE.md changed: %q (init-agents printed %q)", status, out.String())
	}
	if !strings.Contains(gitIn("status", "--porcelain", "--", "AGENTS.md"), "AGENTS.md") {
		t.Errorf("AGENTS.md didn't get the block: init-agents printed %q", out.String())
	}
}

// init-agents says when the repository's agents record no session intent,
// and --intent turns it on in Entire's shared settings; --remove leaves the
// setting alone (it is the team's, not init-agents').
func TestInitAgentsSessionIntent(t *testing.T) {
	repo := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	t.Chdir(repo)
	run := func(args ...string) (string, string, error) {
		t.Helper()
		var out, errout bytes.Buffer
		err := Run(t.Context(), args, strings.NewReader(""), &out, &errout)
		return out.String(), errout.String(), err
	}

	// Without Entire's settings: a note, and --intent refuses to create them.
	if _, errout, err := run(initAgentsCmd); err != nil || !strings.Contains(errout, "entire enable") {
		t.Errorf("init-agents without settings: err %v, stderr %q, want a note naming entire enable", err, errout)
	}
	if _, _, err := run(initAgentsCmd, "--intent"); err == nil || !strings.Contains(err.Error(), "entire enable") {
		t.Errorf("init-agents --intent without settings: err %v, want one naming entire enable", err)
	}
	if _, err := os.Stat(filepath.Join(repo, agentguide.SettingsFile)); !os.IsNotExist(err) {
		t.Errorf("--intent created %s: %v", agentguide.SettingsFile, err)
	}

	// With settings but the intent off: a note naming --intent.
	if err := os.WriteFile(filepath.Join(repo, agentguide.SettingsFile), []byte("{\n  \"enabled\": true\n}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, errout, err := run(initAgentsCmd); err != nil || !strings.Contains(errout, "--intent") {
		t.Errorf("init-agents with intent off: err %v, stderr %q, want a note naming --intent", err, errout)
	}

	// --intent turns it on and says so; then no note, and a rerun changes nothing.
	out, errout, err := run(initAgentsCmd, "--intent")
	if err != nil || !strings.Contains(out, "turned on session_intent in "+agentguide.SettingsFile) || errout != "" {
		t.Errorf("init-agents --intent: err %v, stdout %q, stderr %q", err, out, errout)
	}
	if state, err := agentguide.ReadIntent(repo); err != nil || state != agentguide.IntentOn {
		t.Errorf("after --intent: %v, %v", state, err)
	}
	if out, errout, err := run(initAgentsCmd, "--intent"); err != nil || !strings.HasPrefix(out, "nothing to change") || errout != "" {
		t.Errorf("second init-agents --intent: err %v, stdout %q, stderr %q", err, out, errout)
	}

	// --remove keeps the setting and refuses --intent alongside.
	if _, _, err := run(initAgentsCmd, "--remove", "--intent"); err == nil {
		t.Error("init-agents --remove --intent was accepted")
	}
	if _, _, err := run(initAgentsCmd, "--remove"); err != nil {
		t.Fatal(err)
	}
	if state, err := agentguide.ReadIntent(repo); err != nil || state != agentguide.IntentOn {
		t.Errorf("--remove changed session_intent: %v, %v", state, err)
	}
}
