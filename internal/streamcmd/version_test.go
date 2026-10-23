package streamcmd

import (
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/entireapi"
)

// TestCLIVersionIsTheInstalledCLIs: session.open's cliVersion is the entire
// CLI's version (as checkpoints record it), from the dispatcher's
// ENTIRE_CLI_VERSION, else from `entire version`, never this plugin's.
func TestCLIVersionIsTheInstalledCLIs(t *testing.T) {
	bin := script(t, "entire", `[ "$*" = version ] && { printf 'Entire CLI 0.11.6-nightly.x\nGo version: go1.27.1\n'; exit 0; }; echo "unexpected $*" >&2; exit 2`+"\n")
	creds := entireapi.New(bin, "", t.TempDir())
	var reports []string
	report := func(s string) { reports = append(reports, s) }

	t.Setenv(cliVersionEnv, "0.11.7-from-dispatcher")
	if got := cliVersion(t.Context(), creds, report); got != "0.11.7-from-dispatcher" {
		t.Fatalf("with %s set: cliVersion = %q", cliVersionEnv, got)
	}

	t.Setenv(cliVersionEnv, "")
	if got := cliVersion(t.Context(), creds, report); got != "0.11.6-nightly.x" {
		t.Fatalf("from `entire version`: cliVersion = %q", got)
	}

	broken := entireapi.New(script(t, "broken", "exit 3\n"), "", t.TempDir())
	if got := cliVersion(t.Context(), broken, report); got != "unknown" {
		t.Fatalf("entire failing: cliVersion = %q, want unknown", got)
	}
	if len(reports) != 1 || !strings.Contains(reports[0], "cliVersion is unknown") {
		t.Fatalf("reports = %q, want one unknown-version report", reports)
	}
}
