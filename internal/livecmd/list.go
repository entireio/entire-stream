package livecmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/localfs"
)

// maxStateBytes bounds reading the stream state for list (livestream's own
// bound).
const maxStateBytes = 16 << 20

// listFlags defines `entire live list`'s flags on o.
func listFlags(o *localOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire live list", listUsage, listAbout, errout)
	o.define(flags)
	return flags
}

// runList is `entire live list`: the checkout's Claude sessions, newest
// first, as references attach accepts. It needs no credentials and writes
// nothing.
func runList(ctx context.Context, args []string, out, errout io.Writer) error {
	var o localOptions
	flags := listFlags(&o, errout)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse live list flags: %w", err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	project, home, err := checkoutAndHome(ctx, o)
	if err != nil {
		return err
	}
	listed, err := claude.List(claude.Config{Repo: project.Repo, ClaudeHome: home})
	if err != nil {
		return fmt.Errorf("list Claude sessions: %w", err)
	}
	if len(listed) == 0 {
		_, err := fmt.Fprintf(out, "no Claude sessions in this checkout (%s)\n", project.Repo)
		return writeErr(err)
	}
	streams, err := readStreams(project.Repo)
	if err != nil {
		fmt.Fprintf(errout, "%scannot tell which sessions are streamed: %v\n", statusPrefix, err)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, l := range listed {
		mark := ""
		if closed, ok := streams[l.ID]; ok {
			mark = "\tstream open"
			if closed {
				mark = "\tstream closed"
			}
		}
		fmt.Fprintf(w, "claude:%s\t%s\t%s\t%s%s\n", l.ID, relativeDir(project.Repo, l.Dir), l.Modified.Local().Format("2006-01-02 15:04:05"), size(l.Size), mark)
	}
	return writeErr(w.Flush())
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
