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
	// Self is the caller's own session as the agent running it tells it,
	// for when SelfEnv doesn't reach the caller (not a flag).
	Self AgentSelf
	// Family is the session a live session's ID belongs to (its root):
	// a session and the streams opened for its subagents are one family,
	// left out together as the caller's own and named and remembered once
	// as another's. The caller gives the agents' rule (not a flag); nil:
	// every ID is its own.
	Family func(sessionID string) string
}

func (o *Options) Define(flags *flag.FlagSet) {
	flags.StringVar(&o.Context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
}
