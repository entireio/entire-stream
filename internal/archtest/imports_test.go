// Package archtest enforces the live stream's layering
// (docs/live-stream-architecture.md): dependencies point down only, each
// layer imports only what its row in the architecture's table allows, and
// the final implementation (the live stream, `entire live`) and the ACP
// prototype (`entire stream`) never import each other.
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
		"github.com/entireio/cli/transcript",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/claude", allowed: []string{
		module + "/internal/sessionsource",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
		"github.com/fsnotify/fsnotify",
	}, forbidden: []string{netHTTP}},
	{pkg: module + "/internal/entireapi"},
	{pkg: module + "/internal/livecmd", allowed: []string{
		module + "/internal/claude",
		module + "/internal/sessionsource",
		module + "/internal/livestream",
		module + "/internal/entireapi",
		module + "/internal/localfs",
	}},
}

// final lists the final implementation's packages: the live stream to
// entire-api and its commands.
var final = []string{
	module + "/internal/livecmd",
	module + "/internal/claude",
	module + "/internal/sessionsource",
	module + "/internal/livestream",
	module + "/internal/entireapi",
	module + "/cmd/entire-live",
	module + "/tools/live-stream-replay",
}

// poc lists the ACP prototype's packages.
var poc = []string{
	module + "/internal/streamobserver",
	module + "/internal/acpdebug",
	module + "/internal/acpchat",
	module + "/internal/acpclient",
	module + "/internal/stream",
	module + "/internal/streamcmd",
	module + "/internal/claudehooks",
	module + "/cmd/entire-stream",
	module + "/cmd/acp-chat",
	module + "/cmd/acp-debug-server",
}

// shared lists the packages both may use: helpers with no behaviour of
// either, and this test.
var shared = []string{
	module + "/internal/localfs",
	module + "/internal/archtest",
}

// listed is the part of `go list -json` this test reads.
type listed struct {
	ImportPath   string   `json:"ImportPath"`
	Imports      []string `json:"Imports"`
	Deps         []string `json:"Deps"`
	TestImports  []string `json:"TestImports"`
	XTestImports []string `json:"XTestImports"`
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
				t.Errorf("%s %s (not allowed by docs/live-stream-architecture.md)", ly.pkg, v)
			}
		})
	}
}

// crossings returns the packages of other that l depends on, directly or
// transitively, or that its tests import directly.
func crossings(l listed, other []string) []string {
	var bad []string
	for _, deps := range [][]string{l.Deps, l.TestImports, l.XTestImports} {
		for _, dep := range deps {
			if slices.Contains(other, dep) && !slices.Contains(bad, dep) {
				bad = append(bad, dep)
			}
		}
	}
	return bad
}

// The final implementation never depends on the ACP prototype, and the
// prototype never depends on it: either can change or go away alone.
func TestFinalAndPrototypeAreSeparate(t *testing.T) {
	t.Parallel()
	for _, side := range []struct {
		name        string
		pkgs, other []string
	}{{"final", final, poc}, {"prototype", poc, final}} {
		for _, pkg := range side.pkgs {
			t.Run(side.name+"/"+strings.TrimPrefix(pkg, module+"/"), func(t *testing.T) {
				t.Parallel()
				for _, dep := range crossings(goList(t, pkg), side.other) {
					t.Errorf("%s (%s) depends on %s: the final implementation and the ACP prototype must not import each other (AGENTS.md, docs/live-stream-architecture.md)", pkg, side.name, dep)
				}
			})
		}
	}
}

// Every package of the module is final, prototype or shared, so a new one
// is placed on purpose (and the rule above covers it).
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
		if !slices.Contains(final, pkg) && !slices.Contains(poc, pkg) && !slices.Contains(shared, pkg) {
			t.Errorf("%s is neither final, prototype nor shared: add it to one list in internal/archtest and to AGENTS.md", pkg)
		}
	}
}

// TestCrossingsDetected keeps the separation check honest: direct,
// transitive and test imports are all reported, once.
func TestCrossingsDetected(t *testing.T) {
	t.Parallel()
	const a, b, c = "example.com/a", "example.com/b", "example.com/c"
	got := crossings(listed{
		Imports:      []string{"os", a},
		Deps:         []string{"os", a, b},
		TestImports:  []string{a},
		XTestImports: []string{c},
	}, []string{a, b, c})
	if want := []string{a, b, c}; !slices.Equal(got, want) {
		t.Fatalf("crossings = %v, want %v", got, want)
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
