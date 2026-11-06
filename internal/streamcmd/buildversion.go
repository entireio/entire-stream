package streamcmd

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"runtime/debug"
)

const (
	versionCmd   = "version"
	versionUsage = "entire stream " + versionCmd
)

// versionAbout describes `entire stream version` in its -h.
const versionAbout = `Prints this build of entire-stream: its release version (for a local build,
the pseudo-version Go stamps, or dev) and, when the build recorded it, the
commit it was built from. Each run's part of a session's status log in
.entire/tmp/logs/ starts with the same line.
`

// version is the release this binary is, set when it is released
// (goreleaser: -X github.com/entireio/entire-stream/internal/streamcmd.version=<tag without v>);
// empty in any other build.
var version string

// Version is this build of entire-stream: the release's version, else the
// main module's version the Go toolchain stamped (`go install …@<version>`'s,
// or for `go build` in a checkout a pseudo-version, "+dirty" with
// uncommitted changes), else "dev"; then, when the build recorded it, the
// commit it was built from, "-dirty" with uncommitted changes. E.g.
// "0.1.0 (3efb0231a2b4)", "v0.0.0-20261104212218-3efb0231a2b4
// (3efb0231a2b4)", or "dev" (go run, go test).
func Version() string {
	info, _ := debug.ReadBuildInfo()
	return versionFrom(version, info)
}

// versionFrom is Version for a release version (empty if none) and build
// information (nil if none).
func versionFrom(release string, info *debug.BuildInfo) string {
	v := release
	if v == "" && info != nil && info.Main.Version != "" && info.Main.Version != "(devel)" {
		v = info.Main.Version
	}
	if v == "" {
		v = "dev"
	}
	if info == nil {
		return v
	}
	var rev, dirty string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			if s.Value == "true" {
				dirty = "-dirty"
			}
		}
	}
	if rev == "" {
		return v
	}
	return fmt.Sprintf("%s (%s%s)", v, rev[:min(12, len(rev))], dirty)
}

// runVersion is `entire stream version`: "entire-stream <Version>".
func runVersion(args []string, out, errout io.Writer) error {
	flags := newFlagSet("version", versionUsage, versionAbout, errout)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream version flags: %w", err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if _, err := fmt.Fprintln(out, "entire-stream", Version()); err != nil {
		return fmt.Errorf("write version: %w", err)
	}
	return nil
}
