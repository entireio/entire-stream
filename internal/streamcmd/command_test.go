package streamcmd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/claudehooks"
)

const cwdFlag = "--cwd"

func checkout(t *testing.T) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("PI_CODING_AGENT_DIR", "") // Pi's default: under the temporary HOME
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	return dir
}

func TestFirstUseConsent(t *testing.T) {
	for _, tc := range []struct {
		name, answer           string
		interactive, installed bool
	}{
		{"decline", "n\n", true, false}, {"EOF", "", true, false}, {"noninteractive", "yes\n", false, false}, {"accept", "yes\n", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := checkout(t)
			var out, stderr bytes.Buffer
			// Invalid remote target proves acceptance installs without contacting a server.
			err := Run(t.Context(), []string{cwdFlag, dir, "--server", "https://example.invalid"}, strings.NewReader(tc.answer), &out, &stderr, tc.interactive)
			if err == nil {
				t.Fatal("expected a refusal or invalid local target error")
			}
			project, err := claudehooks.Resolve(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			installed, err := project.Installed(t.Context())
			if err != nil || installed != tc.installed {
				t.Fatalf("installed=%v %v", installed, err)
			}
			if !tc.installed {
				if _, err := os.Stat(filepath.Join(dir, ".claude")); !os.IsNotExist(err) {
					t.Fatal("declined installation created config")
				}
			}
		})
	}
}

func TestExplicitHookCommands(t *testing.T) {
	dir := checkout(t)
	var out, stderr bytes.Buffer
	for _, verb := range []string{"install", "install", "uninstall", "uninstall"} {
		if err := Run(t.Context(), []string{"hooks", verb, cwdFlag, dir}, strings.NewReader(""), &out, &stderr, false); err != nil {
			t.Fatal(err)
		}
	}
	p, err := claudehooks.Resolve(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if installed, err := p.Installed(t.Context()); err != nil || installed {
		t.Fatalf("uninstall failed: %v %v", installed, err)
	}
}

// A Pi extension that can't be written (a symlinked .pi) is a warning:
// Claude's hooks install, the observer can start, and uninstall works.
func TestPiExtensionIsBestEffort(t *testing.T) {
	dir := checkout(t)
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, ".pi")); err != nil {
		t.Fatal(err)
	}
	p, err := claudehooks.Resolve(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, verb := range []string{installAction, "uninstall"} {
		var out, stderr bytes.Buffer
		if err := Run(t.Context(), []string{"hooks", verb, cwdFlag, dir}, strings.NewReader(""), &out, &stderr, false); err != nil {
			t.Fatalf("%s: %v", verb, err)
		}
		if !strings.Contains(stderr.String(), "Warning: Pi extension") {
			t.Fatalf("%s: no warning: %q", verb, stderr.String())
		}
		installed, err := p.Installed(t.Context())
		if err != nil || installed != (verb == "install") {
			t.Fatalf("%s: Claude hooks installed=%v %v", verb, installed, err)
		}
	}
}

func TestHookErrorsHaveNoAgentOutput(t *testing.T) {
	t.Setenv("ENTIRE_STREAM", "invalid endpoint")
	var out, stderr bytes.Buffer
	if err := Run(t.Context(), []string{"hook"}, strings.NewReader(`{"session_id":"s","cwd":"/r","transcript_path":"/t","hook_event_name":"Stop"}`), &out, &stderr, false); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 || stderr.Len() != 0 {
		t.Fatal("observer affected agent stdout/stderr")
	}
}

func TestHelpRequiresNoCheckout(t *testing.T) {
	t.Parallel()
	var out, stderr bytes.Buffer
	if err := Run(t.Context(), []string{"--help"}, strings.NewReader(""), &out, &stderr, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stderr.String(), "hooks install|uninstall") {
		t.Fatal("missing help")
	}
}

func TestConsentCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	cancel()
	if _, err := confirm(ctx, r); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v", err)
	}
}

// A missing default ~/.pi/agent isn't watched (its ancestor would be $HOME);
// an explicit directory is kept even if it doesn't exist yet.
func TestPiAgentDir(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if got, err := piAgentDir("", false); err != nil || got != "" {
		t.Fatalf("missing default: %q, %v", got, err)
	}
	if got, err := piAgentDir("~/custom", false); err != nil || got != filepath.Join(home, "custom") {
		t.Fatalf("explicit: %q, %v", got, err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".pi", "agent"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got, err := piAgentDir("", false); err != nil || got != filepath.Join(home, ".pi", "agent") {
		t.Fatalf("existing default: %q, %v", got, err)
	}
}
