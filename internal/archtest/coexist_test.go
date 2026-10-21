package archtest

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/claudehooks"
)

// The final implementation's hook installer (claude, `entire live hook`) and
// the ACP prototype's (claudehooks, `entire stream hook`) share
// .claude/settings.local.json without importing each other: each installs
// and removes only its own exact command, leaving the other's in place.
func TestHookInstallersCoexist(t *testing.T) {
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("git init: %s %v", out, err)
	}
	live, err := claude.ResolveCheckout(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	acp, err := claudehooks.Resolve(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	installed := func() (bool, bool) {
		t.Helper()
		l, err := live.HooksInstalled(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		a, err := acp.Installed(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return l, a
	}
	settings := func() []byte {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(claude.SettingsPath)))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	change := func(liveSide, install bool) {
		t.Helper()
		if liveSide {
			_, err = live.ChangeHooks(t.Context(), install)
		} else {
			_, err = acp.Change(t.Context(), install)
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, liveFirst := range []bool{true, false} {
		change(liveFirst, true)
		change(!liveFirst, true)
		if l, a := installed(); !l || !a {
			t.Fatalf("both installed: live %v, ACP %v\n%s", l, a, settings())
		}
		both := settings()
		// Installing again changes nothing, in either order.
		change(liveFirst, true)
		change(!liveFirst, true)
		if !bytes.Equal(settings(), both) {
			t.Fatalf("reinstalling changed the settings:\n%s\n%s", both, settings())
		}
		change(liveFirst, false)
		if l, a := installed(); l == liveFirst || a != liveFirst {
			t.Fatalf("after removing one: live %v, ACP %v\n%s", l, a, settings())
		}
		change(!liveFirst, false)
		if l, a := installed(); l || a {
			t.Fatalf("after removing both: live %v, ACP %v\n%s", l, a, settings())
		}
		if data := settings(); bytes.Contains(data, []byte(claude.HookCommand)) || bytes.Contains(data, []byte(claudehooks.Command)) {
			t.Fatalf("hooks left:\n%s", data)
		}
	}
}
