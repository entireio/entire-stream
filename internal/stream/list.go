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

const listUsage = "entire stream list"

// listAbout describes `entire stream list` in its -h.
const listAbout = `Lists this checkout's Claude, Pi, Droid and Cursor sessions, newest first,
as claude:<session-id>, pi:<session-id>, droid:<session-id> and
cursor:<session-id>.
`

// listFlags is `entire stream list`'s flag set: it has no flags (it needs
// no credentials, so no --context), only -h.
func listFlags(errout io.Writer) *flag.FlagSet {
	return agentrun.NewFlagSet("entire stream list", listUsage, listAbout, errout)
}

// runList is `entire stream list`: the checkout's Claude, Pi, Droid and
// Cursor sessions, newest first, as references attach accepts. It needs no
// credentials and writes nothing. If an agent's sessions can't be listed,
// it says so and lists the others'.
func runList(ctx context.Context, args []string, out, errout io.Writer) error {
	flags := listFlags(errout)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream list flags: %w", err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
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
