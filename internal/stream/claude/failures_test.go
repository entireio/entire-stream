//nolint:goconst // the catalogue's rows, with real values
package claude

import (
	"testing"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// Claude's own failures, with real values, as the host fills them.
func TestClaudeFailureMessages(t *testing.T) {
	t.Parallel()
	base := agentrun.Failure{Agent: "Claude", Product: "Claude Code", Program: "claude", Session: "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f",
		Path: "/home/dev/widgets", Machine: "devbox", MinVersion: "2.1.333", Explain: failureMessage}
	with := func(k agentrun.FailureKind, f func(*agentrun.Failure)) agentrun.Failure {
		x := base
		x.Kind = k
		if f != nil {
			f(&x)
		}
		return x
	}
	const ref = "entire stream claude:3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"
	for _, tt := range []struct {
		f         agentrun.Failure
		what, fix string
	}{
		{with(failExited, func(f *agentrun.Failure) { f.LastErrorLine = "Error: API key revoked" }),
			"Claude stopped: Error: API key revoked", "Run " + ref + " in /home/dev/widgets on devbox"},
		{with(failExited, nil), "Claude stopped", "Run " + ref + " in /home/dev/widgets on devbox"},
		{with(failVersion, func(f *agentrun.Failure) { f.Version = "2.1.300" }), "Claude Code 2.1.300 found; the console needs ≥ 2.1.333", "Run claude update, then rerun entire stream claude --console"},
		{with(failVersion, nil), "Claude Code not found on PATH; the console needs ≥ 2.1.333", "Install it (curl -fsSL https://claude.ai/install.sh | bash), then rerun entire stream claude --console"},
		{with(agentrun.FailLoginExpired, nil), "Entire login expired. Your session keeps running here, but the web can't see or control it", "Run entire login in any terminal; it resumes by itself"},
	} {
		what, fix := tt.f.Message()
		if what != tt.what || fix != tt.fix {
			t.Errorf("%s:\n got %q / %q\nwant %q / %q", tt.f.Kind, what, fix, tt.what, tt.fix)
		}
	}
}
