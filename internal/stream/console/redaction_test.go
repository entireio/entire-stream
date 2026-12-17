package console

// These tests change the redact package's configuration, which is the
// process's: none runs in parallel (parallel tests wait until they end),
// and each restores the defaults (resetRedaction).

import (
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
)

const acmeSecret = "ACME-123456"

// resetRedaction restores the redact package's defaults (built-in rules,
// betterleaks only) when t ends.
func resetRedaction(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if err := redact.ConfigureScanners(redact.ScannersConfig{Betterleaks: true}); err != nil {
			t.Errorf("restore the scanners: %v", err)
		}
		redact.ConfigurePII(redact.PIIConfig{})
		redact.ConfigureCustomRules(redact.CustomRulesConfig{})
	})
}

func TestRedactTextWhenScannersDegraded(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	redact.WithScannerDegradedSole(t)
	if got, redacted := redactText("git push origin main"); got != redactedText || !redacted {
		t.Fatalf("redactText = %q, %v", got, redacted)
	}
	if got, redacted := redactText(""); got != "" || redacted {
		t.Fatalf("redactText(\"\") = %q, %v", got, redacted)
	}
}

func TestPermissionFields(t *testing.T) {
	resetRedaction(t)
	redact.ConfigureCustomRules(redact.CustomRulesConfig{User: []redact.LabeledPattern{{Label: "acme", Pattern: "ACME-[0-9]{6}"}}})
	tool := permissionText(acmeSecret+strings.Repeat("x", 300), 256)
	result, ok := normalizePermissionResolve(stdioInMsg{Decision: "deny", Reason: acmeSecret + strings.Repeat("x", 4200)})
	if !ok || strings.Contains(tool, acmeSecret) || strings.Contains(result.Reason, acmeSecret) || len(tool) > 256 || len(result.Reason) > 4096 {
		t.Fatal("permission fields not redacted and bounded")
	}
}

func TestPermissionMultilineText(t *testing.T) {
	resetRedaction(t)
	redact.ConfigureCustomRules(redact.CustomRulesConfig{User: []redact.LabeledPattern{{Label: "acme", Pattern: "ACME-[0-9]{6}"}}})
	text := "read \"a\"\n" + acmeSecret + "\nend"
	got, changed := redactText(text)
	if !changed || strings.Contains(got, acmeSecret) || !strings.HasPrefix(got, "read \"a\"\n") || !strings.HasSuffix(got, "\nend") {
		t.Fatalf("unexpected multiline redaction %q", got)
	}
}
