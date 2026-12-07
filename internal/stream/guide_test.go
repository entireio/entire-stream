package stream

import (
	"bytes"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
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
	asAPerson(t)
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
	if got, want := run(initAgentsCmd), "created .entire/stream-guide.md\ncreated AGENTS.md\ncreated CLAUDE.md\nset "+agentrun.OptInKey+" in this clone's git config: agents may stream their own session here\n"; got != want {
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

// init-agents records the opt-in that lets agents stream their own session
// in the clone's own git config (no commit carries it); run again it
// changes nothing; --remove takes it back.
func TestInitAgentsRecordsTheOptInInTheClonesGitConfig(t *testing.T) {
	asAPerson(t)
	dir := streamtest.Checkout(t)
	t.Chdir(dir)
	ctx := t.Context()
	if agentrun.OptedIn(ctx, dir) {
		t.Fatal("a fresh clone is opted in")
	}
	var out strings.Builder
	if err := runInitAgents(ctx, nil, strings.NewReader(""), &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	if !agentrun.OptedIn(ctx, dir) || !strings.Contains(out.String(), "set "+agentrun.OptInKey+" in this clone's git config") {
		t.Fatalf("not opted in after init-agents; printed:\n%s", out.String())
	}
	out.Reset()
	if err := runInitAgents(ctx, nil, strings.NewReader(""), &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "nothing to change") {
		t.Fatalf("again, printed:\n%s", out.String())
	}
	out.Reset()
	if err := runInitAgents(ctx, []string{"--remove"}, strings.NewReader(""), &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	if agentrun.OptedIn(ctx, dir) || !strings.Contains(out.String(), "unset "+agentrun.OptInKey) {
		t.Fatalf("still opted in after --remove; printed:\n%s", out.String())
	}
}

// asAPerson has init-agents taken for a person's run (the tests have no
// terminal), until the test ends.
func asAPerson(t *testing.T) {
	t.Helper()
	old := personRuns
	personRuns = func(io.Reader) bool { return true }
	t.Cleanup(func() { personRuns = old })
}

// An agent running init-agents (a prompt injection could have it) installs
// the guide but doesn't opt the clone in, and says so; agents can't opt in.
func TestInitAgentsRunByAnAgentDoesntOptIn(t *testing.T) {
	dir := streamtest.Checkout(t)
	t.Chdir(dir)
	t.Setenv("CLAUDECODE", "1")
	var out strings.Builder
	if err := runInitAgents(t.Context(), nil, strings.NewReader(""), &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	if agentrun.OptedIn(t.Context(), dir) || !strings.Contains(out.String(), "not setting "+agentrun.OptInKey+": an agent runs this") || !strings.Contains(out.String(), "created .entire/stream-guide.md") {
		t.Fatalf("opted in %v; printed:\n%s", agentrun.OptedIn(t.Context(), dir), out.String())
	}
}
