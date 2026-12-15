package agentrun

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
)

func writeFakeEntireScript(t *testing.T, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell script test helper")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "entire")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func resetRedaction(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if err := applyRedactionScanners(redactionScannersPayload{Betterleaks: true, Goredact: false}); err != nil {
			t.Errorf("reset scanners: %v", err)
		}
		redact.ConfigurePII(redact.PIIConfig{Enabled: false, Logger: discardRedactionLogger})
		redact.ConfigureCustomRules(redact.CustomRulesConfig{Logger: discardRedactionLogger})
	})
}

func TestConfigureRedaction_AppliesRepoPackPIIUserRulesAndWarnings(t *testing.T) {
	resetRedaction(t)
	bin := writeFakeEntireScript(t, `cat <<'EOF'
{
  "scanners": {"betterleaks": true, "goredact": true},
  "pii": {
    "enabled": true,
    "email": true,
    "custom_patterns": {"TICKET": "PROJ-[0-9]{4}"},
    "user_patterns": [
      {"label": "TICKET", "pattern": "PROJ-[0-9]{4}-[A-Z]+"},
      {"label": "BADGE", "pattern": "BDG-[0-9]{4}"}
    ]
  },
  "inline": {"REPO_SECRET": "rsec_[a-z]{6}"},
  "packs": [{"name": "acme", "version": "1", "rules": [{"id": "acme-key", "regex": "ak_[0-9]{8}"}]}],
  "user_rules": [{"label": "user:all/MY_SECRET", "pattern": "usec_[a-z]{6}"}],
  "user_rules_checked": true,
  "warnings": ["ignoring .entire/settings.local.json (tracked)"]
}
EOF`)

	var reported []string
	status, err := ConfigureRedaction(t.Context(), bin, t.TempDir(), func(line string) {
		reported = append(reported, line)
	})
	if err != nil {
		t.Fatalf("ConfigureRedaction: %v", err)
	}
	if !status.Supported || !status.UserRulesChecked {
		t.Fatalf("status = %+v, want Supported=true UserRulesChecked=true", status)
	}
	if got := status.Summary(); got != "built-in, repo and user rules" {
		t.Fatalf("Summary() = %q", got)
	}
	if len(reported) != 1 || !strings.Contains(reported[0], "ignoring .entire/settings.local.json") {
		t.Fatalf("reported = %v, want warning", reported)
	}

	input := "inline=rsec_abcdef pack=ak_12345678 user=usec_ghijkl pii1=PROJ-1234 pii2=PROJ-1234-SECRET pii3=BDG-9999 email=alice@example.com"
	got := redact.String(input)
	for _, secret := range []string{"rsec_abcdef", "ak_12345678", "usec_ghijkl", "PROJ-1234", "SECRET", "BDG-9999", "alice@example.com"} {
		if strings.Contains(got, secret) {
			t.Errorf("secret %q leaked in %q", secret, got)
		}
	}
}

func TestConfigureRedaction_OlderCLIFailsClosedUnlessOptedIn(t *testing.T) {
	resetRedaction(t)
	bin := writeFakeEntireScript(t, `echo 'Error: unknown command "redaction-config" for "entire"' >&2; exit 1`)

	t.Run("fails closed by default", func(t *testing.T) {
		t.Setenv(allowBuiltinRedactionEnv, "")
		_, err := ConfigureRedaction(t.Context(), bin, t.TempDir(), nil)
		if err == nil {
			t.Fatal("expected error for older CLI without opt-in, got nil")
		}
		if !strings.Contains(err.Error(), allowBuiltinRedactionEnv) {
			t.Fatalf("err = %q, want mention of %s", err.Error(), allowBuiltinRedactionEnv)
		}
	})

	t.Run("allows built-in fallback with explicit env opt-in", func(t *testing.T) {
		t.Setenv(allowBuiltinRedactionEnv, "1")
		var reported []string
		status, err := ConfigureRedaction(t.Context(), bin, t.TempDir(), func(line string) {
			reported = append(reported, line)
		})
		if err != nil {
			t.Fatalf("ConfigureRedaction: %v", err)
		}
		if status.Supported || status.UserRulesChecked {
			t.Fatalf("status = %+v, want Supported=false UserRulesChecked=false", status)
		}
		if !strings.Contains(status.Summary(), "upgrade entire CLI") {
			t.Fatalf("Summary() = %q", status.Summary())
		}
		if len(reported) != 1 || !strings.Contains(reported[0], "does not support redaction-config") {
			t.Fatalf("reported = %v", reported)
		}
	})
}

func TestConfigureRedaction_SymlinkedUserSettingsSummary(t *testing.T) {
	resetRedaction(t)
	bin := writeFakeEntireScript(t, `echo '{"scanners":{"betterleaks":true,"goredact":false},"pii":{"enabled":false},"user_rules_checked":false,"warnings":["user settings ignored"]}'`)

	status, err := ConfigureRedaction(t.Context(), bin, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("ConfigureRedaction: %v", err)
	}
	if !status.Supported || status.UserRulesChecked {
		t.Fatalf("status = %+v", status)
	}
	if got := status.Summary(); got != "built-in and repo rules; user_redaction skipped" {
		t.Fatalf("Summary() = %q", got)
	}
}

func TestConfigureRedaction_FailsClosed(t *testing.T) {
	resetRedaction(t)
	cases := []struct {
		name   string
		script string
		want   string
	}{
		{
			name:   "cli error",
			script: `echo 'user_redaction: invalid json' >&2; exit 1`,
			want:   "user_redaction: invalid json",
		},
		{
			name:   "invalid json",
			script: `echo '{not-json'`,
			want:   "decode redaction config",
		},
		{
			name:   "unknown schema field",
			script: `echo '{"scanners":{"betterleaks":true,"goredact":false},"future_rule_source":true}'`,
			want:   "unknown field",
		},
		{
			name:   "both scanners disabled",
			script: `echo '{"scanners":{"betterleaks":false,"goredact":false}}'`,
			want:   "at least one scanner",
		},
		{
			name:   "uncompilable custom rule",
			script: `echo '{"scanners":{"betterleaks":true,"goredact":false},"inline":{"BAD":"[unclosed"}}'`,
			want:   "failed to compile",
		},
		{
			name:   "invalid PII custom pattern",
			script: `echo '{"scanners":{"betterleaks":true,"goredact":false},"pii":{"enabled":true,"custom_patterns":{"BAD":"[unclosed"}}}'`,
			want:   `pii.custom_patterns["BAD"]`,
		},
		{
			name:   "invalid PII user pattern",
			script: `echo '{"scanners":{"betterleaks":true,"goredact":false},"pii":{"enabled":true,"user_patterns":[{"label":"UBAD","pattern":"[unclosed"}]}}'`,
			want:   `pii.user_patterns["UBAD"]`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bin := writeFakeEntireScript(t, tc.script)
			_, err := ConfigureRedaction(t.Context(), bin, t.TempDir(), nil)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}
