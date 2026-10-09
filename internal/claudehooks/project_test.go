package claudehooks

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func testProject(t *testing.T) *Project {
	t.Helper()
	// Explicit git config files keep init/check-ignore away from developer config.
	// These tests run serially because the production subprocess inherits env.
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "git", "init", "-q", dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("init: %s %v", out, err)
	}
	p, err := Resolve(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestInstallUninstallLocalHooks(t *testing.T) {
	p := testProject(t)
	config := filepath.Join(p.Repo, ".claude")
	if err := os.Mkdir(config, 0o700); err != nil {
		t.Fatal(err)
	}
	shared := []byte(`{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"entire hooks claude-code stop"}]}]}}`)
	if err := os.WriteFile(filepath.Join(config, "settings.json"), shared, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config, "settings.local.json"), []byte(`{"model":"user-choice"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := p.Change(t.Context(), true); err != nil || !changed {
		t.Fatalf("install: %v %v", changed, err)
	}
	if ok, err := p.Installed(t.Context()); err != nil || !ok {
		t.Fatalf("installed: %v %v", ok, err)
	}
	if changed, err := p.Change(t.Context(), true); err != nil || changed {
		t.Fatalf("idempotence: %v %v", changed, err)
	}
	if _, err := git(t.Context(), p.Repo, "check-ignore", "--quiet", "--", SettingsPath); err != nil {
		t.Fatal("settings not ignored", err)
	}
	if _, err := os.Stat(filepath.Join(p.Repo, ".gitignore")); !os.IsNotExist(err) {
		t.Fatal("wrote committed .gitignore")
	}
	got, err := os.ReadFile(filepath.Join(config, "settings.json"))
	if err != nil || !bytes.Equal(got, shared) {
		t.Fatal("changed shared hooks")
	}
	if _, err := p.Change(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	got, err = os.ReadFile(filepath.Join(config, "settings.local.json"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(got, []byte("hooks")) || !bytes.Contains(got, []byte("user-choice")) {
		t.Fatalf("uninstall lost settings: %s", got)
	}
}

func TestTrackedLocalSettingsRefused(t *testing.T) {
	p := testProject(t)
	path := filepath.Join(p.Repo, filepath.FromSlash(SettingsPath))
	if err := os.Mkdir(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := git(t.Context(), p.Repo, "add", "--", SettingsPath); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Change(t.Context(), true); err == nil {
		t.Fatal("changed tracked settings")
	}
}

func TestSymlinkSettingsRefused(t *testing.T) {
	for _, target := range []string{"directory", "file", "exclude"} {
		t.Run(target, func(t *testing.T) {
			p := testProject(t)
			outside := t.TempDir()
			path := filepath.Join(p.Repo, ".claude")
			dest := outside
			if target != "directory" {
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(path, "settings.local.json")
				if target == "exclude" {
					path = filepath.Join(p.gitDir, "info", "exclude")
					if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
						t.Fatal(err)
					}
				}
				dest = filepath.Join(outside, "data")
				if err := os.WriteFile(dest, []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Symlink(dest, path); err != nil {
				t.Skipf("symlinks unavailable: %v", err)
			}
			if _, err := p.Change(t.Context(), true); err == nil {
				t.Fatal("followed symlink")
			}
		})
	}
}

func TestSubdirectoryResolvesCheckout(t *testing.T) {
	p := testProject(t)
	sub := filepath.Join(p.Repo, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	got, err := Resolve(context.Background(), sub)
	if err != nil || got.Repo != p.Repo {
		t.Fatalf("%v %v", got, err)
	}
}
