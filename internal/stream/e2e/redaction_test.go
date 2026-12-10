//go:build unix

//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const acmeSecret = "ACME-123456"

// writeSettings writes the checkout's .entire/settings.json.
func (r *rig) writeSettings(body string) {
	r.t.Helper()
	dir := filepath.Join(r.repo, ".entire")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "settings.json"), []byte(body), 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// A repo's own redaction rule applies to everything a console session
// sends: the permission request's summary (the terminal shows it so too),
// and the session's transcript events (the prompt, Claude's text), in the
// same session.
func TestConsoleRedactsWithTheRepoRules(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{Turns: map[string][]streamtest.FakeStep{
		"ship " + acmeSecret: {{Tool: "Bash", Input: "deploy " + acmeSecret, Ask: true}, {Text: "shipped " + acmeSecret}},
	}})
	r.writeSettings(`{"redaction":{"custom_redactions":{"acme":"ACME-[0-9]{6}"}}}`)
	x := r.start("claude", "--console")
	x.see(startNotice)
	x.send("ship " + acmeSecret)
	x.see("? #1 Allow Bash: deploy REDACTED [y/n]")
	x.send("y")
	x.see("shipped")
	id := r.sessionID()
	r.waitKind(id, "turn.end")
	x.send("/exit")
	if code := x.exit(); code != 0 {
		t.Fatalf("exit %d; printed:\n%s", code, x.out)
	}
	streamtest.WaitFor(t, "the session closed", func() bool {
		stored := r.model.Stored(id)
		return len(stored) > 0 && stored[len(stored)-1] == streamtest.KindClose
	})
	var host, transcript []string
	for _, c := range r.model.Calls() {
		host = append(host, string(c.Body))
	}
	for _, b := range r.model.Received() {
		transcript = append(transcript, string(b))
	}
	for what, sent := range map[string]string{"host calls": strings.Join(host, "\n"), "transcript": strings.Join(transcript, "\n")} {
		if strings.Contains(sent, acmeSecret) || !strings.Contains(sent, "REDACTED") {
			t.Fatalf("%s sent:\n%s", what, sent)
		}
	}
	if !strings.Contains(strings.Join(host, "\n"), `"summary":"deploy REDACTED"`) {
		t.Fatalf("host calls:\n%s", strings.Join(host, "\n"))
	}
}

// Redaction settings that can't be applied refuse the console before
// anything is sent or Claude starts, saying what to fix.
func TestConsoleRefusesBrokenRedactionSettings(t *testing.T) {
	r := newRig(t, streamtest.ClaudeScenario{})
	r.writeSettings(`{"redaction":{"custom_redactions":{"acme":"ACME-("}}}`)
	x := r.start("claude", "--console")
	if code := x.exit(); code == 0 {
		t.Fatalf("exit 0; printed:\n%s", x.out)
	}
	if out := x.out.String(); !strings.Contains(out, "the repo's redaction settings can't be applied") ||
		!strings.Contains(out, "1 of 1 custom redaction rule(s)") {
		t.Fatalf("printed:\n%s", out)
	}
	if args := r.claude.Args(t); args != nil {
		t.Fatalf("claude ran: %q", args)
	}
	if calls, sent := r.model.Calls(), r.model.Received(); len(calls) != 0 || len(sent) != 0 {
		t.Fatalf("sent %d host calls, %d transcript requests", len(calls), len(sent))
	}
}
