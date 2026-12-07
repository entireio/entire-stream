//go:build agentcontract

//nolint:goconst // the tests' literal inputs and outputs, as written
package claude

// Contract tests of the headless Claude the console drives, against the real
// claude on PATH (mise run test:agents): init reports the version and the
// permission mode, a permission request goes over --permission-prompt-tool
// stdio and back, an interrupt ends the turn, and End ends Claude. Every
// test but the version's needs a model reply, so a login: they run with
// ANTHROPIC_API_KEY set and are skipped without it.

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/agentcontract"
)

// headlessRun starts the real claude headless in a new checkout, with args
// after the driver's, a home of its own and the login from the environment.
func headlessRun(t *testing.T, args ...string) (*Headless, *outputs, agentcontract.Checkout) {
	t.Helper()
	agentcontract.Require(t, "claude")
	if os.Getenv("ANTHROPIC_API_KEY") == "" {
		t.Skip("needs a model reply: set ANTHROPIC_API_KEY")
	}
	c := agentcontract.Checkouts(t)[0]
	t.Setenv("CLAUDE_CONFIG_DIR", agentcontract.Home(t))
	o := newOutputs()
	o.wait = 3 * time.Minute // a real model's reply
	h, err := StartHeadless(HeadlessConfig{Bin: "claude", Dir: c.Dir,
		Args: HeadlessArgs(agentcontract.NewUUID(t), false, append([]string{"--model", "haiku"}, args...))}, o.on)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Stop(); <-h.Done() }) //nolint:errcheck // it may have exited
	return h, o, c
}

func TestContractHeadlessVersion(t *testing.T) {
	agentcontract.Require(t, "claude")
	v, err := Version(t.Context(), "claude")
	if err != nil {
		t.Fatal(err)
	}
	if !VersionAtLeast(v, MinConsoleVersion) {
		t.Fatalf("claude %s is older than MinConsoleVersion %s", v, MinConsoleVersion)
	}
}

// Init reports Claude's mode each turn, as the flags set it.
func TestContractHeadlessInitReportsMode(t *testing.T) {
	for _, mode := range []string{"default", "acceptEdits", "plan"} {
		t.Run(mode, func(t *testing.T) {
			h, o, _ := headlessRun(t, "--permission-mode", mode)
			if err := h.Send("reply with just OK"); err != nil {
				t.Fatal(err)
			}
			init := o.waitFor(t, OutInit)
			if init.Init.PermissionMode != mode || !VersionAtLeast(init.Init.Version, MinConsoleVersion) {
				t.Fatalf("init = %#v, want mode %s and a version from %s", init.Init, mode, MinConsoleVersion)
			}
			if r := o.waitFor(t, OutResult); r.Result.Reason != "completed" {
				t.Fatalf("result = %#v", r.Result)
			}
			// Every turn starts with its init: End and the status line rely on it.
			if err := h.Send("reply with just OK again"); err != nil {
				t.Fatal(err)
			}
			if init := o.waitFor(t, OutInit); init.Init.PermissionMode != mode {
				t.Fatalf("the second turn's init = %#v", init.Init)
			}
			o.waitFor(t, OutResult)
		})
	}
}

// A tool Claude asks about comes as a permission request; Allow runs it.
func TestContractHeadlessPermissionRoundTrip(t *testing.T) {
	h, o, c := headlessRun(t)
	if err := h.Send("Use the Bash tool to run exactly: touch contract-ok"); err != nil {
		t.Fatal(err)
	}
	p := o.waitFor(t, OutPermission)
	if p.Permission.Tool != "Bash" || p.Permission.RequestID == "" {
		t.Fatalf("permission = %#v", p.Permission)
	}
	if err := h.Allow(p.Permission.RequestID, p.Permission.Input); err != nil {
		t.Fatal(err)
	}
	if r := o.waitFor(t, OutResult); r.Result.Reason != "completed" {
		t.Fatalf("result = %#v", r.Result)
	}
	if _, err := os.Stat(filepath.Join(c.Dir, "contract-ok")); err != nil {
		t.Fatalf("the allowed command did not run: %v", err)
	}
}

// An interrupt during a tool ends the turn as interrupted.
func TestContractHeadlessInterrupt(t *testing.T) {
	h, o, _ := headlessRun(t, "--allowedTools", "Bash(sleep:*)")
	if err := h.Send("Use the Bash tool to run exactly: sleep 60"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutInit)
	for !hasToolUse(o.waitFor(t, OutMessage).Message, "Bash") { // up to the tool call
		continue
	}
	if err := h.Interrupt(); err != nil {
		t.Fatal(err)
	}
	if r := o.waitFor(t, OutResult); r.Result.Reason != "interrupted" {
		t.Fatalf("result = %#v", r.Result)
	}
}

// End on an idle session closes stdin and Claude exits by itself.
func TestContractHeadlessEnd(t *testing.T) {
	h, o, _ := headlessRun(t)
	if err := h.Send("reply with just OK"); err != nil {
		t.Fatal(err)
	}
	o.waitFor(t, OutResult)
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.Stopped() || h.ExitCode() != 0 {
		t.Fatalf("End: stopped %v, exit %d", h.Stopped(), h.ExitCode())
	}
}

func hasToolUse(m Message, tool string) bool {
	for _, b := range m.Blocks {
		if b.Kind == BlockToolUse && b.Tool == tool {
			return true
		}
	}
	return false
}
