package agentrun

import (
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"slices"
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
type Options struct{ Context string }

func (o *Options) Define(flags *flag.FlagSet) {
	flags.StringVar(&o.Context, "context", "", "Entire login `NAME` (default: $ENTIRE_CONTEXT, then the active one)")
}

// Args are o as the flags that give it, for a run of the same command.
func (o Options) Args() []string {
	if o.Context == "" {
		return nil
	}
	return []string{"--context", o.Context}
}

// RunsProgram reports whether command line args runs program name: its
// first word's base name, or, under a shell or a script runtime (sh, bash,
// node, bun), its second word's; ".exe" aside (npm's opencode.exe).
func RunsProgram(args, name string) bool {
	_, ok := ProgramArgs(args, name)
	return ok
}

// ProgramArgs is the arguments command line args gives program name, and
// whether args runs it (RunsProgram).
func ProgramArgs(args, name string) ([]string, bool) {
	words := strings.Fields(args)
	if len(words) > 1 && slices.Contains([]string{"sh", "bash", "zsh", "node", "bun"}, filepath.Base(words[0])) {
		words = words[1:]
	}
	if len(words) == 0 || strings.TrimSuffix(filepath.Base(words[0]), ".exe") != name {
		return nil, false
	}
	return words[1:], true
}

// FirstOperand is args' first word that isn't an option or the value of
// one of valued (options given as "--opt value"; "--opt=value" is one
// word): a subcommand, if args has one; "" when there is none.
func FirstOperand(args, valued []string) string {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "-") {
			return a
		}
		if slices.Contains(valued, a) {
			i++
		}
	}
	return ""
}
