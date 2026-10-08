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
