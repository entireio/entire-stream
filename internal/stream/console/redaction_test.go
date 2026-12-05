package console

// These tests change the redact package's configuration, which is the
// process's: none runs in parallel (parallel tests wait until they end),
// and each restores the defaults (resetRedaction).

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
)

const (
	settingsFile = ".entire/settings.json"
	acmeSecret   = "ACME-123456"
	acmeSettings = `{"redaction":{"custom_redactions":{"acme":"ACME-[0-9]{6}"}}}`
)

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

// repoWith is a new git checkout with files (slash paths, under it).
func repoWith(t *testing.T, files map[string]string) string {
	t.Helper()
	repo := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v %s", err, out)
	}
	for name, body := range files {
		path := filepath.Join(repo, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return repo
}

// What the host sends to entire-api is redacted with the repo's own rules
// too: a permission summary, the asking subagent, task commands, subagent
// descriptions, a failure's values; the terminals see the agent's last
// stderr line redacted the same way.
func TestHostRedactsWithTheRepoRules(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	resetRedaction(t)
	var logged []string
	what, err := ConfigureRedaction(t.Context(), repoWith(t, map[string]string{settingsFile: acmeSettings}),
		func(s string) { logged = append(logged, s) })
	if err != nil {
		t.Fatal(err)
	}
	if what != "secrets redacted (built-in rules and the repo's redaction settings: 1 custom rule)" || len(logged) != 0 {
		t.Fatalf("applied %q, logged %q", what, logged)
	}
	r := newHostRig(t, true)
	r.h.cfg.Checkout = "/work/" + acmeSecret
	r.drv.exit = Exit{Code: 2, LastLine: "Error: no access to " + acmeSecret}
	r.do(evReport{Report{Kind: ReportTurnStart, Version: "2.1.3", Model: "model-" + acmeSecret, PermissionMode: "mode-" + acmeSecret}},
		evReport{Report{Kind: ReportTasks, Tasks: []Task{{ID: "b1", Command: "deploy " + acmeSecret}}}},
		evReport{Report{Kind: ReportSubagents, Subagents: []Subagent{{ID: "a1", Description: "check " + acmeSecret, Type: "x"}}}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "deploy " + acmeSecret,
			SubagentID: "a1", Subagent: "check " + acmeSecret}}})
	r.send(t)
	r.do(evExited{})
	sent := strings.Join(r.send(t), "\n")
	r.api.mu.Lock()
	raw := strings.Join(r.api.raw, "\n")
	r.api.mu.Unlock()
	for _, s := range []string{sent, raw} {
		if strings.Contains(s, acmeSecret) || !strings.Contains(s, "REDACTED") {
			t.Fatalf("to entire-api:\n%s", s)
		}
	}
	for _, want := range []string{`"summary":"deploy REDACTED"`, `"command":"deploy REDACTED"`, `"description":"check REDACTED"`,
		`"path":"/work/REDACTED"`, `"model":"model-REDACTED"`, `"permission_mode":"mode-REDACTED"`} {
		if !strings.Contains(raw, want) {
			t.Fatalf("no %s in what was sent:\n%s", want, raw)
		}
	}
	if got := r.shown(); !contains(got, "failure: Claude exited: Error: no access to REDACTED (Resume it with `entire stream claude:"+testSession+" --console`)") {
		t.Fatalf("shown %q", got)
	}
}

// settings.local.json overrides settings.json key by key, as the CLI
// merges them; its scanner keys are ignored, and a local file git tracks
// is ignored whole, unread (a block that wouldn't parse included); a
// second configuration sets exactly the repo's rules, none of the first's
// left over.
func TestRedactionSettingsMerge(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	resetRedaction(t)
	repo := repoWith(t, map[string]string{
		settingsFile: `{"enabled":true,"redaction":{"custom_redactions":{"acme":"ACME-[0-9]{6}"},` +
			`"pii":{"enabled":false,"email":false}}}`,
		".entire/settings.local.json": `{"redaction":{"custom_redactions":{"beta":"BETA-[0-9]{4}"},"pii":{"enabled":true},` +
			`"betterleaks":{"enabled":false}}}`,
	})
	var logged []string
	what, err := ConfigureRedaction(t.Context(), repo, func(s string) { logged = append(logged, s) })
	if err != nil {
		t.Fatal(err)
	}
	if what != "secrets redacted (built-in rules and the repo's redaction settings: 2 custom rules, PII)" {
		t.Fatalf("applied %q", what)
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "scanner settings are ignored in .entire/settings.local.json") {
		t.Fatalf("logged %q", logged)
	}
	got, _ := redactText("ship " + acmeSecret + " and BETA-1234 to a@example.com, call +1 415 555 0100")
	if strings.Contains(got, acmeSecret) || strings.Contains(got, "BETA-1234") || !strings.Contains(got, "a@example.com") ||
		strings.Contains(got, "415 555 0100") {
		t.Fatalf("redacted %q", got) // email off from settings.json, PII on from the local file
	}

	// Tracked, the local file is the team's: ignored, even one whose
	// block wouldn't parse.
	local := filepath.Join(repo, ".entire", "settings.local.json")
	if err := os.WriteFile(local, []byte(`{"redaction":{"custom_redaction":{"beta":"BETA-[0-9]{4}"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.CommandContext(t.Context(), "git", "-C", repo, "add", ".entire/settings.local.json").CombinedOutput(); err != nil {
		t.Fatalf("git add: %v %s", err, out)
	}
	logged = nil
	what, err = ConfigureRedaction(t.Context(), repo, func(s string) { logged = append(logged, s) })
	if err != nil {
		t.Fatal(err)
	}
	if what != "secrets redacted (built-in rules and the repo's redaction settings: 1 custom rule)" ||
		len(logged) != 1 || !strings.Contains(logged[0], "git tracks it") {
		t.Fatalf("applied %q, logged %q", what, logged)
	}
	// The first configuration's PII and BETA rule are gone.
	got, _ = redactText("ship " + acmeSecret + " and BETA-1234, call +1 415 555 0100")
	if got != "ship REDACTED and BETA-1234, call +1 415 555 0100" {
		t.Fatalf("redacted %q", got)
	}
	// A repo with no custom rules: the earlier ACME rule is gone too.
	what, err = ConfigureRedaction(t.Context(), repoWith(t, nil), func(s string) { t.Errorf("logged %q", s) })
	if err != nil || what != "secrets redacted (built-in rules; the repo's redaction settings add none)" {
		t.Fatalf("applied %q, %v", what, err)
	}
	if got, _ = redactText("ship " + acmeSecret); got != "ship "+acmeSecret {
		t.Fatalf("redacted %q", got)
	}
}

// A repo without settings, or whose settings have no redaction block,
// gets the built-in rules, and says so.
func TestRedactionSettingsNone(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	resetRedaction(t)
	for _, files := range []map[string]string{nil, {settingsFile: `{"enabled":true,"newer_key":1}`}} {
		what, err := ConfigureRedaction(t.Context(), repoWith(t, files), func(s string) { t.Errorf("logged %q", s) })
		if err != nil || what != "secrets redacted (built-in rules; the repo's redaction settings add none)" {
			t.Fatalf("%v: applied %q, %v", files, what, err)
		}
	}
}

// Settings that declare redaction but can't be applied refuse the
// console, naming what to fix: nothing is sent with fewer rules than the
// repo asks for.
func TestRedactionSettingsRefused(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	resetRedaction(t)
	for name, c := range map[string]struct {
		files map[string]string
		want  string
	}{
		"bad json": {map[string]string{settingsFile: `{"redaction":`}, "parse .entire/settings.json"},
		"unknown key": {map[string]string{settingsFile: `{"redaction":{"custom_redaction":{}}}`},
			"unknown field \"custom_redaction\" (if your entire CLI is newer than this plugin, run `entire plugin upgrade stream`; otherwise fix the key)"},
		"rule won't build": {map[string]string{settingsFile: `{"redaction":{"custom_redactions":{"x":"("}}}`}, "1 of 1 custom redaction rule(s)"},
		"rule matches ''":  {map[string]string{settingsFile: `{"redaction":{"custom_redactions":{"x":"a*"}}}`}, "1 of 1 custom redaction rule(s)"},
		"no scanner": {map[string]string{settingsFile: `{"redaction":{"betterleaks":{"enabled":false}}}`},
			"turns both secret scanners off"},
		"pii pattern": {map[string]string{settingsFile: `{"redaction":{"pii":{"enabled":true,"custom_patterns":{"x":"("}}}}`},
			"redaction.pii.custom_patterns"},
		"bad local": {map[string]string{".entire/settings.local.json": `{"redaction":{"pii":{"enabled":"yes"}}}`},
			"parse .entire/settings.local.json's redaction"},
		"bad pack": {map[string]string{".entire/redactors/acme.yaml": "rules: [not a rule"}, "rule pack file(s) in .entire/redactors"},
	} {
		_, err := ConfigureRedaction(t.Context(), repoWith(t, c.files), func(string) {})
		if err == nil || !strings.Contains(err.Error(), "the repo's redaction settings can't be applied") || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
	if runtime.GOOS == "windows" {
		return // a symlink needs a privilege there
	}
	repo := repoWith(t, map[string]string{"elsewhere/settings.json": acmeSettings})
	if err := os.Symlink(filepath.Join(repo, "elsewhere"), filepath.Join(repo, ".entire")); err != nil {
		t.Fatal(err)
	}
	if _, err := ConfigureRedaction(t.Context(), repo, func(string) {}); err == nil || !strings.Contains(err.Error(), "no symlinks") {
		t.Fatalf("a symlinked .entire: %v", err)
	}
}

// When the scanners degraded (goredact failing with betterleaks off),
// nothing of a text is sent: the transcript stream stops then, and the
// host sends only the placeholder.
func TestRedactTextWhenScannersDegraded(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	redact.WithScannerDegradedSole(t)
	if got, redacted := redactText("git push origin main"); got != redactedText || !redacted {
		t.Fatalf("redactText = %q, %v", got, redacted)
	}
	if got, redacted := redactText(""); got != "" || redacted {
		t.Fatalf("redactText(\"\") = %q, %v", got, redacted)
	}
}
