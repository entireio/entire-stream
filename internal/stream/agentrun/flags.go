package agentrun

import (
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
	// EndOn, set by `entire stream attach --end-on-stdin-eof` (not a flag of
	// Define), is the plugin host's pipe: its EOF (the host's session ended,
	// or the host died) closes the attached session (Attach).
	EndOn io.Reader
}

func (o *Options) Define(flags *flag.FlagSet) {
	flags.StringVar(&o.Context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
}
