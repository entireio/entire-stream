package agentguide

import (
	"os/exec"
	"testing"
)

func TestPiConsoleProtocol(t *testing.T) {
	node := requireNodeTS(t)
	cmd := exec.CommandContext(t.Context(), node, "testdata/pi-console.mjs")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Pi console: %v\n%s", err, out)
	}
}
