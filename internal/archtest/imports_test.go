// Package archtest enforces the live stream's layering
// (docs/stream-architecture.md): dependencies point down only, each
// layer imports only what its row in the architecture's table allows, and
// every package of the module is placed on purpose.
package archtest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const (
	module  = "github.com/entireio/entire-stream"
	netHTTP = "net/http"
	cobra   = "github.com/spf13/cobra"
)

// layer is one row of the architecture's import table.
type layer struct {
	pkg string
	// allowed lists the non-standard-library packages pkg may import directly.
	allowed []string
	// forbidden lists standard-library packages pkg must not import
	// directly (e.g. no HTTP in layers that must not know the network).
	forbidden []string
	// stdlibOnly also requires every transitive dependency to be standard
	// library.
	stdlibOnly bool
}

var layers = []layer{
	{pkg: module + "/internal/livestream", stdlibOnly: true},
	{pkg: module + "/internal/sessionsource", allowed: []string{
		module + "/internal/livestream",
		"github.com/entireio/cli/redact",
		"github.com/entireio/cli/transcript",
		"golang.org/x/text/unicode/norm",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/claude", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/trigger",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/pi", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/trigger",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/droid", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/trigger",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/trigger", allowed: []string{
		module + "/internal/localfs",
		"github.com/fsnotify/fsnotify",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/cursor", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/trigger",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/codex", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/trigger",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
		// A resumed session's combined log holds its lines redacted.
		"github.com/entireio/cli/redact",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/opencode", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/trigger",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
		// The session log holds each exported message redacted.
		"github.com/entireio/cli/redact",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/entireapi"},
	{pkg: module + "/internal/selfupdate", stdlibOnly: true},
	{pkg: module + "/internal/stream/agentrun", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/livestream",
		module + "/internal/entireapi",
		module + "/internal/selfupdate",
		module + "/internal/localfs",
		cobra,
	}},
	// The console (--console): the one exception to passive observation,
	// driving an agent through the Driver its agent's command implements.
	{pkg: module + "/internal/stream/console", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/livestream",
		module + "/internal/entireapi",
		module + "/internal/localfs",
		// the repo's redaction settings, applied to the host's process, and
		// what the host reports (permission summaries, task commands,
		// subagent descriptions, failure values) and the agent's last
		// stderr line, redacted with them as the transcript is
		"github.com/entireio/cli/redact",
		"golang.org/x/term", // the terminal's line editing
		// the socket's peer user, the agent's job object
		"golang.org/x/sys/unix",
		"golang.org/x/sys/windows",
	}},
	// Each agent's command uses agentrun and its own agent package, never
	// another agent's; Claude's also the console (stream/console is no
	// agent's command: it knows no agent, and an agent's command builds on
	// it by implementing its Driver), as AGENTS.md and the architecture's
	// table say.
	{pkg: module + "/internal/stream/claude", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/stream/console",
		module + "/internal/claude",
		cobra,
	}},
	{pkg: module + "/internal/stream/pi", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/pi",
		cobra,
	}},
	{pkg: module + "/internal/stream/droid", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/droid",
		cobra,
	}},
	{pkg: module + "/internal/stream/cursor", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/cursor",
		cobra,
	}},
	{pkg: module + "/internal/stream/codex", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/codex",
		cobra,
	}},
	{pkg: module + "/internal/stream/opencode", allowed: []string{
		module + "/internal/stream/agentrun",
		module + "/internal/opencode",
		cobra,
	}},
	// The root command routes to the agents' commands.
	{pkg: module + "/internal/agentguide", allowed: []string{
		module + "/internal/localfs",
		"github.com/yuin/goldmark/ast",
		"github.com/yuin/goldmark/parser",
		"github.com/yuin/goldmark/text",
	}},
	{pkg: module + "/internal/stream", allowed: []string{
		module + "/internal/agentguide",
		module + "/internal/stream/agentrun",
		module + "/internal/stream/console", // a console host's watcher
		module + "/internal/stream/claude",
		module + "/internal/stream/pi",
		module + "/internal/stream/droid",
		module + "/internal/stream/cursor",
		module + "/internal/stream/codex",
		module + "/internal/stream/opencode",
		module + "/internal/livestream",
		cobra,
		// list's table, styled as the entire CLI styles its own: when (the
		// CLI's interactive.ShouldStyle), its palette, Lip Gloss to apply it.
		"github.com/charmbracelet/lipgloss",
		"github.com/entireio/cli/cmd/entire/cli/interactive",
		"github.com/entireio/cli/cmd/entire/cli/palette",
	}},
}

// final lists the final implementation's packages: the live stream to
// entire-api and its commands.
var final = []string{
	module + "/internal/stream",
	module + "/internal/agentguide",
	module + "/internal/stream/agentrun",
	module + "/internal/stream/console",
	module + "/internal/stream/claude",
	module + "/internal/stream/pi",
	module + "/internal/stream/droid",
	module + "/internal/stream/cursor",
	module + "/internal/stream/codex",
	module + "/internal/stream/opencode",
	module + "/internal/claude",
	module + "/internal/pi",
	module + "/internal/droid",
	module + "/internal/trigger",
	module + "/internal/cursor",
	module + "/internal/codex",
	module + "/internal/opencode",
	module + "/internal/sessionsource",
	module + "/internal/livestream",
	module + "/internal/entireapi",
	module + "/internal/selfupdate",
	module + "/cmd/entire-stream",
	module + "/tools/stream-replay",
	module + "/tools/live-session-fake",
}

// shared lists the packages that are not part of the live stream's
// behaviour: helpers with no behaviour of their own, and this test.
var shared = []string{
	module + "/internal/localfs",
	module + "/internal/archtest",
	module + "/internal/agentcontract",
	module + "/internal/stream/streamtest",
	module + "/internal/stream/e2e",
}

// listed is the part of `go list -json` this test reads.
type listed struct {
	ImportPath string   `json:"ImportPath"`
	Imports    []string `json:"Imports"`
	Deps       []string `json:"Deps"`
}

func goList(t *testing.T, pkg string) listed {
	t.Helper()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), "go", "list", "-json", pkg)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list %s: %v\n%s", pkg, err, stderr.String())
	}
	var l listed
	if err := json.Unmarshal(out, &l); err != nil {
		t.Fatalf("decode go list %s: %v", pkg, err)
	}
	return l
}

// standard reports whether path is a standard-library package: its first
// element has no dot (as the go command decides).
func standard(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}

// violations returns the imports of l that its layer doesn't allow.
func violations(ly layer, l listed) []string {
	var bad []string
	for _, imp := range l.Imports {
		if slices.Contains(ly.forbidden, imp) || (!standard(imp) && !slices.Contains(ly.allowed, imp)) {
			bad = append(bad, "imports "+imp)
		}
	}
	if ly.stdlibOnly {
		for _, dep := range l.Deps {
			if !standard(dep) {
				bad = append(bad, "depends on "+dep)
			}
		}
	}
	return bad
}

func TestLayerImports(t *testing.T) {
	t.Parallel()
	for _, ly := range layers {
		t.Run(strings.TrimPrefix(ly.pkg, module+"/"), func(t *testing.T) {
			t.Parallel()
			for _, v := range violations(ly, goList(t, ly.pkg)) {
				t.Errorf("%s %s (not allowed by docs/stream-architecture.md)", ly.pkg, v)
			}
		})
	}
}

// Every package of the module is final or shared, so a new one is placed on
// purpose (and, if it is a layer, gets a row above).
func TestEveryPackageIsClassified(t *testing.T) {
	t.Parallel()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), "go", "list", module+"/...")
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, stderr.String())
	}
	for pkg := range strings.FieldsSeq(string(out)) {
		if !slices.Contains(final, pkg) && !slices.Contains(shared, pkg) {
			t.Errorf("%s is neither final nor shared: add it to one list in internal/archtest and to AGENTS.md", pkg)
		}
	}
}

// TestViolationsDetected keeps the checker honest: forbidden direct and
// transitive imports are reported.
func TestViolationsDetected(t *testing.T) {
	t.Parallel()
	const ok, upward = "example.com/ok", "example.com/upward"
	ly := layer{pkg: "p", allowed: []string{ok}, forbidden: []string{netHTTP}, stdlibOnly: true}
	got := violations(ly, listed{
		Imports: []string{"fmt", netHTTP, ok, upward},
		Deps:    []string{"fmt", ok},
	})
	want := []string{"imports " + netHTTP, "imports " + upward, "depends on " + ok}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("violations = %v, want %v", got, want)
	}
}
