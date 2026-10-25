package streamcmd

import (
	"cmp"
	"context"
	"encoding/json"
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
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/pi"
)

// maxStateBytes bounds reading the stream state for list (livestream's own
// bound).
const maxStateBytes = 16 << 20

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

// runList is `entire stream list`: the checkout's Claude, Pi and Codex
// sessions, newest first, as references attach accepts. It needs no
// credentials, writes nothing and never starts Codex's daemon. If an
// agent's sessions can't be listed, it says so and lists the others'.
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
	claudeRows, claudeErr := claudeListed(project.Repo)
	if claudeErr != nil {
		fmt.Fprintf(errout, "%scannot list Claude sessions: %v\n", statusPrefix, claudeErr)
	}
	piRows, piErr := piListed(project.Repo)
	if piErr != nil {
		fmt.Fprintf(errout, "%scannot list Pi sessions: %v\n", statusPrefix, piErr)
	}
	codexRows, codexRan, codexErr := codexListed(ctx, project.Repo, errout)
	if codexErr != nil {
		fmt.Fprintf(errout, "%scannot list Codex sessions: %v\n", statusPrefix, codexErr)
	}
	// Codex skipped (not installed, or no daemon) is neither a success nor
	// a failure: the error is for every agent that ran failing.
	ran, failed := 2, 0
	for _, err := range []error{claudeErr, piErr, codexErr} {
		if err != nil {
			failed++
		}
	}
	if codexRan {
		ran++
	}
	if failed == ran {
		return errors.New("cannot list the checkout's sessions")
	}
	rows := slices.Concat(claudeRows, piRows, codexRows)
	if len(rows) == 0 && failed > 0 {
		return nil // the failures are reported; "no sessions" would mislead
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintf(out, "no Claude, Pi or Codex sessions in this checkout (%s)\n", project.Repo)
		return writeErr(err)
	}
	slices.SortFunc(rows, func(a, b listed) int {
		return cmp.Or(b.modified.Compare(a.modified), strings.Compare(a.ref, b.ref))
	})
	streams, err := readStreams(project.Repo)
	if err != nil {
		fmt.Fprintf(errout, "%scannot tell which sessions are streamed: %v\n", statusPrefix, err)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, l := range rows {
		mark := ""
		if closed, ok := streams[l.id]; ok {
			mark = "\tstream open"
			if closed {
				mark = "\tstream closed"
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

func writeErr(err error) error {
	if err != nil {
		return fmt.Errorf("write the list: %w", err)
	}
	return nil
}

// readStreams reads the stream state's sessions (whether each is closed),
// read only and never through a symbolic link. No state is no sessions.
func readStreams(repo string) (map[string]bool, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	for _, name := range strings.Split(stateDir, "/") {
		child, err := localfs.Child(root, name)
		_ = root.Close()
		if errors.Is(err, fs.ErrNotExist) {
			return map[string]bool{}, nil
		}
		if err != nil {
			return nil, fmt.Errorf("the stream state's directory: %w", err)
		}
		root = child
	}
	defer root.Close()
	data, err := localfs.Read(root, filepath.Base(streamState), maxStateBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]bool{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the stream state: %w", err)
	}
	var state map[string]struct {
		Closed bool `json:"closed"`
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("the stream state %s is corrupt: %w", filepath.Join(repo, streamState), err)
	}
	streams := make(map[string]bool, len(state))
	for id, e := range state {
		streams[id] = e.Closed
	}
	return streams, nil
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

// size is n bytes, readable; "-" when unknown (negative).
func size(n int64) string {
	switch {
	case n < 0:
		return "-"
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
