package stream

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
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

// runVersion is `entire stream version`: "entire-stream <Version>".
func runVersion(args []string, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet("version", versionUsage, versionAbout, errout)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream version flags: %w", err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if _, err := fmt.Fprintln(out, "entire-stream", agentrun.Version()); err != nil {
		return fmt.Errorf("write version: %w", err)
	}
	return nil
}
