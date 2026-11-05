package streamcmd

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// listFlags is `entire stream list`'s flag set: it has no flags (it needs
// no credentials, so no --context), only -h.
func listFlags(errout io.Writer) *flag.FlagSet {
	return newFlagSet("entire stream list", listUsage, listAbout, errout)
}

// listed is one row of `entire stream list`: a session as a reference
// attach accepts.
type listed struct {
	ref, id, dir string
	modified     time.Time
	size         int64
}

// runList is `entire stream list`: the checkout's Claude, Pi and Droid
// sessions, newest first, as references attach accepts. It needs no
// credentials and writes nothing. If an agent's sessions can't be listed, it
// says so and lists the others'.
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
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	var rows []listed
	failed := 0
	for _, a := range agents {
		agentRows, err := listAgent(&a, project.Repo)
		if err != nil {
			failed++
			fmt.Fprintf(errout, "%scannot list %s sessions: %v\n", statusPrefix, a.name, err)
		}
		rows = append(rows, agentRows...)
	}
	if failed == len(agents) {
		return errors.New("cannot list the checkout's sessions")
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintf(out, "no Claude, Pi or Droid sessions in this checkout (%s)\n", project.Repo)
		return writeErr(err)
	}
	slices.SortFunc(rows, func(a, b listed) int {
		return cmp.Or(b.modified.Compare(a.modified), strings.Compare(a.ref, b.ref))
	})
	streams, err := readSaved(project.Repo)
	if err != nil {
		fmt.Fprintf(errout, "%scannot tell which sessions are streamed: %v\n", statusPrefix, err)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, l := range rows {
		mark := ""
		if saved, ok := streams[l.id]; ok {
			mark = "\tstream open"
			if saved.Closed {
				mark = "\tstream closed"
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s%s\n", l.ref, relativeDir(project.Repo, l.dir), l.modified.Local().Format("2006-01-02 15:04:05"), size(l.size), mark)
	}
	return writeErr(w.Flush())
}

// listAgent is the checkout's sessions of a, as rows.
func listAgent(a *agent, repo string) ([]listed, error) {
	agentSessions, err := a.open(repo, nil)
	if err != nil {
		return nil, err
	}
	rows, err := agentSessions.list()
	for i := range rows {
		rows[i].ref = a.program + ":" + rows[i].id
	}
	return rows, err
}

func writeErr(err error) error {
	if err != nil {
		return fmt.Errorf("write the list: %w", err)
	}
	return nil
}

// readSaved reads the saved stream of each session in the checkout's
// stream state, read only and never through a symbolic link. No state is no
// sessions.
func readSaved(repo string) (map[string]livestream.Saved, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range strings.Split(streamsDir, "/") {
		child, err := localfs.Child(root, name)
		_ = root.Close()
		if errors.Is(err, fs.ErrNotExist) {
			return map[string]livestream.Saved{}, nil
		}
		if err != nil {
			return nil, fmt.Errorf("the stream state's directory: %w", err)
		}
		root = child
	}
	defer root.Close()
	saved, err := livestream.ReadSaved(root)
	if err != nil {
		return nil, fmt.Errorf("read the stream state %s: %w", filepath.Join(repo, streamsDir), err)
	}
	return saved, nil
}

// relativeDir is dir relative to the checkout root ("." for the root).
func relativeDir(repo, dir string) string { return sessionfiles.NewCheckout(repo).Relative(dir) }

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
