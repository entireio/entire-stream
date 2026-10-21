package claude

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// testCheckout is a new git checkout, away from the developer's git config.
// Tests using it don't run in parallel: git inherits the environment.
func testCheckout(t *testing.T) *Checkout {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("init: %s %v", out, err)
	}
	c, err := ResolveCheckout(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Installing writes `entire live hook` for every event, keeps other settings
// and hooks, keeps the file out of git and is idempotent; uninstalling
// removes only our hooks.
func TestInstallUninstallHooks(t *testing.T) {
	c := testCheckout(t)
	config := filepath.Join(c.Repo, ".claude")
	if err := os.Mkdir(config, 0o700); err != nil {
		t.Fatal(err)
	}
	other := `{"model":"user-choice","hooks":{"Stop":[{"matcher":"","futureGroup":"keep","hooks":[{"type":"command","command":"entire stream hook","timeout":2},{"type":"command","command":"my-hook"}]}]}}`
	if err := os.WriteFile(filepath.Join(config, settingsFile), []byte(other), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := c.ChangeHooks(t.Context(), true); err != nil || !changed {
		t.Fatalf("install: %v %v", changed, err)
	}
	if ok, err := c.HooksInstalled(t.Context()); err != nil || !ok {
		t.Fatalf("installed: %v %v", ok, err)
	}
	if changed, err := c.ChangeHooks(t.Context(), true); err != nil || changed {
		t.Fatalf("not idempotent: %v %v", changed, err)
	}
	data, err := os.ReadFile(filepath.Join(config, settingsFile))
	if err != nil {
		t.Fatal(err)
	}
	var settings struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
			Hooks   []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
				Timeout int    `json:"timeout"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(data, &settings); err != nil {
		t.Fatal(err)
	}
	for _, event := range hookEvents {
		groups := settings.Hooks[event]
		last := groups[len(groups)-1]
		if h := last.Hooks; last.Matcher != "" || len(h) != 1 || h[0].Command != "entire live hook" || h[0].Type != "command" || h[0].Timeout != 2 {
			t.Errorf("%s: %+v", event, groups)
		}
	}
	if out, err := exec.CommandContext(t.Context(), "git", "-C", c.Repo, "status", "--porcelain", "--untracked-files=all").CombinedOutput(); err != nil || len(out) != 0 {
		t.Fatalf("git status = %q, %v; want the settings ignored", out, err)
	}

	if _, err := c.ChangeHooks(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	removed, err := os.ReadFile(filepath.Join(config, settingsFile))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(removed, []byte(HookCommand)) {
		t.Fatalf("our hook remains: %s", removed)
	}
	for _, want := range []string{"user-choice", "futureGroup", "entire stream hook", "my-hook"} {
		if !bytes.Contains(removed, []byte(want)) {
			t.Errorf("uninstall lost %s: %s", want, removed)
		}
	}
}

func TestTrackedSettingsRefused(t *testing.T) {
	c := testCheckout(t)
	path := filepath.Join(c.Repo, filepath.FromSlash(SettingsPath))
	if err := os.Mkdir(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := gitCmd(t.Context(), c.Repo, "add", "--", SettingsPath); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ChangeHooks(t.Context(), true); err == nil || !strings.Contains(err.Error(), "tracked") {
		t.Fatalf("changed tracked settings: %v", err)
	}
}

func TestSymlinkedSettingsRefused(t *testing.T) {
	c := testCheckout(t)
	if err := os.Symlink(t.TempDir(), filepath.Join(c.Repo, ".claude")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := c.ChangeHooks(t.Context(), true); err == nil {
		t.Fatal("followed a symlinked .claude")
	}
}

func TestMalformedSettingsAreNotOverwritten(t *testing.T) {
	t.Parallel()
	for _, data := range []string{`null`, `[]`, `{"hooks":null}`, `{"hooks":{"Stop":null}}`, `{"hooks":{"Stop":{}}}`, `{"hooks":{"Stop":[{"hooks":null}]}}`, `{"hooks":{"Stop":[3]}}`, `{`} {
		if _, err := mergeHooks([]byte(data), true); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}

// EnsureExcluded adds its rule once, and none when git already ignores the
// path.
func TestEnsureExcluded(t *testing.T) {
	c := testCheckout(t)
	const path, rule = ".entire/tmp/streaming.json", "/.entire/tmp/"
	for range 2 {
		if err := c.EnsureExcluded(t.Context(), path, rule, "# test"); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(c.Repo, ".git", "info", "exclude"))
	if err != nil || strings.Count(string(data), "\n"+rule+"\n") != 1 {
		t.Fatalf("info/exclude = %q, %v", data, err)
	}
}
