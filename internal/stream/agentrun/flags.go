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

// Options are the flags of the commands that stream (claude, attach).
type Options struct {
	Context   string
	NoHeadsUp bool // --no-heads-up (claude and attach only)
}

func (o *Options) Define(flags *flag.FlagSet) {
	flags.StringVar(&o.Context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
}

// DefineHeadsUp adds --no-heads-up, of the commands that stream Claude
// sessions.
func (o *Options) DefineHeadsUp(flags *flag.FlagSet) {
	flags.BoolVar(&o.NoHeadsUp, "no-heads-up", false, "Claude sessions: don't tell (the log, the desktop, Claude) of other live sessions editing the same files")
}
