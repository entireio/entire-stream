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

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/droid"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/pi"
)

// listOptions are `entire stream list`'s flags: without --live it lists
// the checkout's own sessions and needs no credentials.
type listOptions struct {
	streamOptions // --context, for --live

	live, touching, json bool
}

// listFlags is `entire stream list`'s flag set.
func listFlags(o *listOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire stream list", listUsage, listAbout, errout)
	o.define(flags)
	flags.BoolVar(&o.json, "json", false, "with --live: print the server's sessions as JSON")
	flags.BoolVar(&o.live, "live", false, "list the repo's live sessions in Entire (everyone's you may see), not this checkout's")
	flags.BoolVar(&o.touching, "touching", false, "with --live: only those that edited the paths given, or else the files changed in the working tree")
	return flags
}

// listed is one row of `entire stream list`: a session as a reference
// attach accepts.
type listed struct {
	ref, id, dir string
	modified     time.Time
	size         int64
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
// credentials and writes nothing. With --live, it is runListLive. If an agent's sessions can't be listed,
// it says so and lists the others'.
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
		return runListLive(ctx, o, paths, out, errout)
	case o.touching || o.json || o.context != "":
		return errors.New("--touching, --json and --context go with --live")
	case len(paths) > 0:
		return fmt.Errorf("unexpected arguments %q", paths)
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	claudeRows, claudeErr := claudeListed(project.Repo)
	if claudeErr != nil {
		fmt.Fprintf(errout, "cannot list Claude sessions: %v\n", claudeErr)
	}
	piRows, piErr := piListed(project.Repo)
	if piErr != nil {
		fmt.Fprintf(errout, "cannot list Pi sessions: %v\n", piErr)
	}
	droidRows, droidErr := droidListed(project.Repo)
	if droidErr != nil {
		fmt.Fprintf(errout, "cannot list Droid sessions: %v\n", droidErr)
	}
	cursorRows, cursorErr := cursorListed(project.Repo)
	if cursorErr != nil {
		fmt.Fprintf(errout, "cannot list Cursor sessions: %v\n", cursorErr)
	}
	if claudeErr != nil && piErr != nil && droidErr != nil && cursorErr != nil {
		return errors.New("cannot list the checkout's sessions")
	}
	rows := slices.Concat(claudeRows, piRows, droidRows, cursorRows)
	if len(rows) == 0 {
		_, err := fmt.Fprintf(out, "no Claude, Pi, Droid or Cursor sessions in this checkout (%s)\n", project.Repo)
		return writeErr(err)
	}
	slices.SortFunc(rows, func(a, b listed) int {
		return cmp.Or(b.modified.Compare(a.modified), strings.Compare(a.ref, b.ref))
	})
	root, err := openStreams(project.Repo)
	streams := map[string]livestream.Saved{}
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	if root != nil {
		defer root.Close()
		if streams, err = livestream.ReadSaved(root); err != nil {
			err = fmt.Errorf("read the stream state %s: %w", filepath.Join(project.Repo, streamsDir), err)
		}
	}
	if err != nil {
		fmt.Fprintf(errout, "cannot tell which sessions are streamed: %v\n", err)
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
		if root != nil {
			if h, live := liveHolder(root, l.id); live {
				mark = fmt.Sprintf("\tstreaming now (pid %d)", h.PID)
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s%s\n", l.ref, relativeDir(project.Repo, l.dir), l.modified.Local().Format("2006-01-02 15:04:05"), size(l.size), mark)
	}
	return writeErr(w.Flush())
}

// claudeListed is the checkout's Claude sessions, as rows.
func claudeListed(repo string) ([]listed, error) {
	home, err := claudeHome(os.Getenv(claudeHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := claude.List(claude.Config{Repo: repo, ClaudeHome: home})
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", home, err)
	}
	rows := make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: "claude:" + l.ID, id: l.ID, dir: l.Dir, modified: l.Modified, size: l.Size})
	}
	return rows, nil
}

// piListed is the checkout's Pi sessions, as rows.
func piListed(repo string) ([]listed, error) {
	home, err := piHome(os.Getenv(piHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := pi.List(pi.Config{Repo: repo, PiHome: home})
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", home, err)
	}
	rows := make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: "pi:" + l.ID, id: l.ID, dir: l.Dir, modified: l.Modified, size: l.Size})
	}
	return rows, nil
}

// droidListed is the checkout's Droid sessions, as rows.
func droidListed(repo string) ([]listed, error) {
	home, err := droidHome(os.Getenv(droidHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := droid.List(droid.Config{Repo: repo, Home: home})
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", home, err)
	}
	rows := make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: "droid:" + l.ID, id: l.ID, dir: l.Dir, modified: l.Modified, size: l.Size})
	}
	return rows, nil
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
	root, err := openStreams(repo)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]livestream.Saved{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	saved, err := livestream.ReadSaved(root)
	if err != nil {
		return nil, fmt.Errorf("read the stream state %s: %w", filepath.Join(repo, streamsDir), err)
	}
	return saved, nil
}

// openStreams opens the checkout's stream state directory, read only and
// never through a symbolic link; an fs.ErrNotExist when there is none.
func openStreams(repo string) (*os.Root, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range strings.Split(streamsDir, "/") {
		child, err := localfs.Child(root, name)
		_ = root.Close()
		if err != nil {
			return nil, fmt.Errorf("the stream state's directory: %w", err)
		}
		root = child
	}
	return root, nil
}

// relativeDir is dir relative to the checkout root ("." for the root).
func relativeDir(repo, dir string) string {
	for _, root := range []string{repo, resolved(repo)} {
		if rel, err := filepath.Rel(root, dir); err == nil && filepath.IsLocal(rel) {
			return rel
		}
	}
	return dir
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
