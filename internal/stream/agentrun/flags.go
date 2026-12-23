package agentrun

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"
)

// NewFlagSet is a command's flag set; -h prints its synopsis, about,
// flags (if any) and the environment.
func NewFlagSet(name, synopsis, about string, errout io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(errout)
	flags.Usage = func() {
		fmt.Fprintf(errout, "Usage: %s\n\n%s", synopsis, about)
		if d := defaults(flags); d != "" {
			fmt.Fprintf(errout, "\nFlags:\n%s", d)
		}
	}
	return flags
}

// defaults is what flags.PrintDefaults prints.
func defaults(flags *flag.FlagSet) string {
	out := flags.Output()
	var b strings.Builder
	flags.SetOutput(&b)
	flags.PrintDefaults()
	flags.SetOutput(out)
	return b.String()
}

// Options are the flags of the commands that stream (the agent commands).
type Options struct {
	Context string
	// OnAttachStart, when non-nil, runs concurrently with Follow inside Attach
	// after StartStreaming succeeds (used by `entire stream attach --console`).
	// When set, Attach suppresses human-readable lines on Out so Out stays
	// dedicated to the protocol stream. Call finish on explicit End to flush
	// and close the transcript. Returning without it leaves the stream open.
	OnAttachStart func(ctx context.Context, s *Streaming, sessionID, agent, repoDir string, report func(string), finish func()) error
}

func (o *Options) Define(flags *flag.FlagSet) {
	flags.StringVar(&o.Context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
}
