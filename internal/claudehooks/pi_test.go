package claudehooks

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestPiExtension runs the extension's own test under Node 22.18+ (which
// loads .ts files without flags), when installed.
func TestPiExtension(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	v, err := exec.CommandContext(t.Context(), node, "-p", "process.versions.node").Output()
	if err != nil {
		t.Fatal(err)
	}
	var major, minor int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(v)), "%d.%d", &major, &minor); err != nil || major < 22 || (major == 22 && minor < 18) {
		t.Skipf("node %s cannot load .ts files without flags", strings.TrimSpace(string(v)))
	}
	out, err := exec.CommandContext(t.Context(), node, "--test", "pi_extension_test.mjs").CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

func TestPiExtensionInstall(t *testing.T) {
	p := testProject(t)
	repo := p.Repo
	if _, err := p.Change(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	// Claude's hooks don't need the extension.
	if ok, err := p.Installed(t.Context()); err != nil || !ok {
		t.Fatalf("Claude hooks not installed: %v %v", ok, err)
	}
	if ok, err := p.PiInstalled(t.Context()); err != nil || ok {
		t.Fatalf("extension installed before install: %v %v", ok, err)
	}
	if _, err := p.ChangePi(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(repo, ".pi", "extensions", "entire-stream", "index.ts"))
	if err != nil || !bytes.Equal(data, piExtension) {
		t.Fatalf("extension not written: %v", err)
	}
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "status", "--porcelain").Output(); err != nil || len(out) != 0 {
		t.Fatalf("install left files git would show: %v\n%s", err, out)
	}
	if ok, err := p.PiInstalled(t.Context()); err != nil || !ok {
		t.Fatalf("not installed: %v %v", ok, err)
	}
	if _, err := p.ChangePi(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(repo, ".pi", "extensions", "entire-stream")
	if _, err := os.Stat(folder); !os.IsNotExist(err) {
		t.Fatalf("extension folder left: %v", err)
	}

	// A user's file in the folder survives uninstall, and so does the folder.
	if _, err := p.ChangePi(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "notes.md"), []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ChangePi(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(folder, "notes.md")); err != nil {
		t.Fatalf("user file removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(folder, "index.ts")); !os.IsNotExist(err) {
		t.Fatalf("extension left: %v", err)
	}

	// Another version of the extension (its marker, another body) is removed.
	if err := os.WriteFile(filepath.Join(folder, "index.ts"), []byte(piMarker+" (older version)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := p.ChangePi(t.Context(), false); err != nil || !changed {
		t.Fatalf("older extension not removed: %v %v", changed, err)
	}
	if _, err := os.Stat(filepath.Join(folder, "index.ts")); !os.IsNotExist(err) {
		t.Fatalf("older extension left: %v", err)
	}

	// A file without the marker is not ours: kept, and uninstall says so.
	if err := os.WriteFile(filepath.Join(folder, "index.ts"), []byte("someone else's"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ChangePi(t.Context(), false); err == nil {
		t.Fatal("uninstall removed a foreign extension silently")
	}
	if data, err := os.ReadFile(filepath.Join(folder, "index.ts")); err != nil || string(data) != "someone else's" {
		t.Fatalf("foreign extension not kept: %q %v", data, err)
	}
}

// Install never replaces someone else's extension.
func TestPiExtensionInstallRefusesForeign(t *testing.T) {
	p := testProject(t)
	path := filepath.Join(p.Repo, filepath.FromSlash(PiExtensionPath))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	mine := []byte("someone else's")
	if err := os.WriteFile(path, mine, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ChangePi(t.Context(), true); err == nil {
		t.Fatal("install replaced the file")
	}
	if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, mine) {
		t.Fatalf("file not kept: %q %v", data, err)
	}
}
