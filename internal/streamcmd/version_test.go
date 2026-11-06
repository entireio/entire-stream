package streamcmd

import (
	"bytes"
	"runtime/debug"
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

// TestVersionNamesTheBuild: the release version, else `go install`'s module
// version, else dev; then the commit the build recorded, -dirty with
// uncommitted changes.
func TestVersionNamesTheBuild(t *testing.T) {
	t.Parallel()
	vcs := func(rev, modified string) []debug.BuildSetting {
		return []debug.BuildSetting{{Key: "vcs", Value: "git"}, {Key: "vcs.revision", Value: rev}, {Key: "vcs.modified", Value: modified}}
	}
	const (
		rev     = "3efb0231a2b4c5d6e7f80910111213141516171a"
		devel   = "(devel)" // the main module's version in a go build
		release = "0.1.0"
	)
	for _, c := range []struct {
		name    string
		release string
		info    *debug.BuildInfo
		want    string
	}{
		{"no build info", "", nil, "dev"},
		{"go run or go test", "", &debug.BuildInfo{Main: debug.Module{Version: devel}}, "dev"},
		{"go build, clean", "", &debug.BuildInfo{Main: debug.Module{Version: devel}, Settings: vcs(rev, "false")}, "dev (3efb0231a2b4)"},
		{"go build, dirty", "", &debug.BuildInfo{Settings: vcs(rev, "true")}, "dev (3efb0231a2b4-dirty)"},
		{"go install @version", "", &debug.BuildInfo{Main: debug.Module{Version: "v0.1.0"}}, "v0.1.0"},
		{"release", release, &debug.BuildInfo{Main: debug.Module{Version: devel}, Settings: vcs(rev, "false")}, release + " (3efb0231a2b4)"},
		{"release, no build info", release, nil, release},
	} {
		if got := versionFrom(c.release, c.info); got != c.want {
			t.Errorf("%s: versionFrom = %q, want %q", c.name, got, c.want)
		}
	}
}

// `entire stream version` prints the build; it takes no arguments.
func TestVersionCommand(t *testing.T) {
	t.Parallel()
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"version"}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), "entire-stream "+Version()+"\n"; got != want {
		t.Errorf("version printed %q, want %q", got, want)
	}
	if err := Run(t.Context(), []string{"version", "extra"}, strings.NewReader(""), &out, &errout); err == nil {
		t.Error("version with an argument succeeded")
	}
}
