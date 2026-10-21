// Package archtest enforces the live stream's layering
// (docs/live-stream-architecture.md): dependencies point down only, and each
// layer imports only what its row in the architecture's table allows.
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
		module + "/internal/claudehooks",
		module + "/internal/localfs",
		"github.com/entireio/cli/transcript",
		"github.com/fsnotify/fsnotify",
	}},
	{pkg: module + "/internal/entireapi"},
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
				t.Errorf("%s %s (not allowed by docs/live-stream-architecture.md)", ly.pkg, v)
			}
		})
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
