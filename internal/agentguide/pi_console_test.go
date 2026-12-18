package agentguide

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestPiConsoleProtocol(t *testing.T) {
	node := "node"
	if os.Getenv("REQUIRE_PI_CONSOLE_TEST") != "1" {
		node = requireNodeTS(t)
	}
	dir := t.TempDir()
	write(t, dir, "ext.ts", PiExtension)
	cmd := exec.CommandContext(t.Context(), node, "testdata/pi-console.mjs", filepath.Join(dir, "ext.ts"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Pi console: %v\n%s", err, out)
	}
}
