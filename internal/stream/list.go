package stream

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

const listUsage = "entire stream list [--live [--touching [paths...]] [--json] [--context NAME]]"

// listAbout describes `entire stream list` in its -h.
const listAbout = `Lists this checkout's Claude, Pi, Droid and Cursor sessions, newest first,
as claude:<session-id>, pi:<session-id>, droid:<session-id> and
cursor:<session-id>. It needs no login.

With --live, lists the repo's live sessions in Entire instead (everyone's,
with write access to the repo; else your own); with --touching, only those that
edited the paths given (relative to this folder), or with none given the
files changed in the working tree (git status, the first 100).
`

// listOptions are `entire stream list`'s flags: without --live it lists
// the checkout's own sessions and needs no credentials.
type listOptions struct {
	agentrun.ListLiveOptions // --context, --touching, --json

	live bool
}

// listFlags is `entire stream list`'s flag set.
func listFlags(o *listOptions, errout io.Writer) *flag.FlagSet {
	flags := agentrun.NewFlagSet("entire stream list", listUsage, listAbout, errout)
	o.Define(flags)
	flags.BoolVar(&o.JSON, "json", false, "with --live: print the server's sessions as JSON")
	flags.BoolVar(&o.live, "live", false, "list the repo's live sessions in Entire (everyone's you may see), not this checkout's")
	flags.BoolVar(&o.Touching, "touching", false, "with --live: only those that edited the paths given, or else the files changed in the working tree")
	return flags
}

// parseInterleaved parses args with flags, the flags before and after the
// arguments (list --live --touching a.go --json): an argument that starts
// with - is a flag, unless it comes after --. It returns the arguments.
func parseInterleaved(flags *flag.FlagSet, args []string) ([]string, error) {
	var rest []string
	for {
		if err := flags.Parse(args); err != nil {
			return nil, err //nolint:wrapcheck // the caller says which flags
		}
		left := flags.Args()
		if consumed := len(args) - len(left); consumed > 0 && args[consumed-1] == "--" && !takesValue(flags, args[:consumed-1]) {
			return append(rest, left...), nil // after --: all arguments
		}
		i := slices.IndexFunc(left, func(a string) bool { return strings.HasPrefix(a, "-") && a != "-" })
		if i < 0 {
			return append(rest, left...), nil
		}
		rest = append(rest, left[:i]...)
		args = left[i:]
	}
}

// takesValue reports whether the last of args is a flag that takes the
// next argument as its value (--context --: the -- is its value, not the
// end of the flags).
func takesValue(flags *flag.FlagSet, args []string) bool {
	if len(args) == 0 {
		return false
	}
	last := args[len(args)-1]
	if !strings.HasPrefix(last, "-") || strings.Contains(last, "=") {
		return false
	}
	f := flags.Lookup(strings.TrimPrefix(strings.TrimPrefix(last, "-"), "-"))
	if f == nil {
		return false
	}
	b, isBool := f.Value.(interface{ IsBoolFlag() bool })
	return !isBool || !b.IsBoolFlag()
}

// runList is `entire stream list`: the checkout's Claude, Pi, Droid and
// Cursor sessions, newest first, as references attach accepts. It needs no
// credentials and writes nothing. With --live, it is agentrun.ListLive. If
// an agent's sessions can't be listed, it says so and lists the others'.
func runList(ctx context.Context, args []string, out, errout io.Writer) error {
	var o listOptions
	flags := listFlags(&o, errout)
	paths, err := parseInterleaved(flags, args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream list flags: %w", err)
	}
	switch {
	case o.live:
		return agentrun.ListLive(ctx, o.ListLiveOptions, paths, out, errout)
	case o.Touching || o.JSON || o.Context != "":
		return errors.New("--touching, --json and --context go with --live")
	case len(paths) > 0:
		return fmt.Errorf("unexpected arguments %q", paths)
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	var rows []agentrun.Listed
	failed := 0
	agents := []struct {
		name string
		list func(repo string) ([]agentrun.Listed, error)
	}{{"Claude", claude.List}, {"Pi", pi.List}, {"Droid", droid.List}, {"Cursor", cursor.List}}
	for _, a := range agents {
		listed, err := a.list(project.Repo)
		if err != nil {
			fmt.Fprintf(errout, "cannot list %s sessions: %v\n", a.name, err)
			failed++
		}
		rows = append(rows, listed...)
	}
	if failed == len(agents) {
		return errors.New("cannot list the checkout's sessions")
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintf(out, "no Claude, Pi, Droid or Cursor sessions in this checkout (%s)\n", project.Repo)
		return writeErr(err)
	}
	slices.SortFunc(rows, func(a, b agentrun.Listed) int {
		return cmp.Or(b.Modified.Compare(a.Modified), strings.Compare(a.Ref, b.Ref))
	})
	streams, err := agentrun.ReadSaved(project.Repo)
	if err != nil {
		fmt.Fprintf(errout, "cannot tell which sessions are streamed: %v\n", err)
	}
	root, err := agentrun.OpenStreams(project.Repo) // for the runs streaming now
	if err == nil {
		defer root.Close()
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, l := range rows {
		mark := ""
		if saved, ok := streams[l.ID]; ok {
			mark = "\tstream open"
			if saved.Closed {
				mark = "\tstream closed"
			}
		}
		if root != nil {
			if h, live := agentrun.LiveHolder(root, l.ID); live {
				mark = fmt.Sprintf("\tstreaming now (pid %d)", h.PID)
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s%s\n", l.Ref, agentrun.RelativeDir(project.Repo, l.Dir), l.Modified.Local().Format("2006-01-02 15:04:05"), size(l.Size), mark)
	}
	return writeErr(w.Flush())
}

func writeErr(err error) error {
	if err != nil {
		return fmt.Errorf("write the list: %w", err)
	}
	return nil
}

// size is n bytes, readable.
func size(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
