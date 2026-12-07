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
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/entireio/cli/cmd/entire/cli/interactive"
	"github.com/entireio/cli/cmd/entire/cli/palette"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/claude"
	"github.com/entireio/entire-stream/internal/stream/codex"
	"github.com/entireio/entire-stream/internal/stream/cursor"
	"github.com/entireio/entire-stream/internal/stream/droid"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/pi"
)

const listUsage = "entire stream list [--unstreamed | --live [--touching [paths...]] [--json] [--context NAME]]"

// listAbout describes `entire stream list` in its -h.
const listAbout = `Lists the Claude, Pi, Droid, Cursor, Codex and OpenCode sessions streamed
from this checkout (at some time, or now), newest first, as
claude:<session-id>, pi:<session-id>, droid:<session-id>,
cursor:<session-id>, codex:<session-id> and opencode:<session-id>. Codex's
come from its saved session files ($CODEX_HOME, else ~/.codex); their size
isn't shown. OpenCode's come from their session logs here
(.entire/tmp/opencode/); opencode isn't run. It needs no login.

With --unstreamed, lists instead the agent sessions run in this repo that
were never streamed from it, the ones you can still resume and stream.

With --live, lists the repo's live sessions in Entire instead (everyone's,
with write access to the repo; else your own); with --touching, only those that
edited the paths given (relative to this folder), or with none given the
files changed in the working tree (git status, the first 100).
`

// listOptions are `entire stream list`'s flags: without --live it lists
// the checkout's own sessions and needs no credentials.
type listOptions struct {
	agentrun.ListLiveOptions // --context, --touching, --json

	live       bool
	unstreamed bool // only the sessions never streamed from the checkout
}

// listFlags is `entire stream list`'s flag set.
func listFlags(o *listOptions, errout io.Writer) *flag.FlagSet {
	flags := agentrun.NewFlagSet("entire stream list", listUsage, listAbout, errout)
	o.Define(flags)
	flags.BoolVar(&o.JSON, "json", false, "with --live: print the server's sessions as JSON")
	flags.BoolVar(&o.unstreamed, "unstreamed", false, "list only the agent sessions run in this repo that were never streamed")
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

// runList is `entire stream list`: the checkout's Claude, Pi, Droid,
// Cursor, Codex and OpenCode sessions that were streamed from it (its
// stream state has them) or are streaming now, newest first, as
// <agent>:<id> references. A session never streamed from the checkout is
// left out; with --unstreamed only those are listed, by SESSION, LAST
// ACTIVITY and SIZE (the stream's columns would say nothing). It needs no credentials, writes nothing and runs nothing of
// Codex or OpenCode. With --live, it is agentrun.ListLive. If an agent's sessions can't be listed, it says so
// and lists the others'.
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
	case o.live && o.unstreamed:
		return errors.New("--unstreamed lists this checkout's sessions; --live the repo's live sessions in Entire: use one")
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
	}{{"Claude", claude.List}, {"Pi", pi.List}, {"Droid", droid.List}, {"Cursor", cursor.List}, {"Codex", func(repo string) ([]agentrun.Listed, error) {
		return codex.List(ctx, repo, func(msg string) { fmt.Fprintln(errout, msg) })
	}}, {"OpenCode", func(repo string) ([]agentrun.Listed, error) {
		return opencode.List(ctx, repo)
	}}}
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
	if len(rows) == 0 && failed > 0 {
		return nil // the failures are reported; "no sessions" would mislead
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintf(out, "no Claude, Pi, Droid, Cursor, Codex or OpenCode sessions in this checkout (%s)\n", project.Repo)
		return writeErr(err)
	}
	slices.SortFunc(rows, func(a, b agentrun.Listed) int {
		return cmp.Or(b.Modified.Compare(a.Modified), strings.Compare(a.Ref, b.Ref))
	})
	streams, err := agentrun.ReadSaved(project.Repo)
	if err != nil {
		return fmt.Errorf("cannot tell which sessions are streamed: %w", err)
	}
	root, err := agentrun.OpenStreams(project.Repo) // for the runs streaming now
	if err == nil {
		defer root.Close()
	}
	cells := make([][]string, 0, len(rows))
	for _, l := range rows {
		saved, ok := streams[l.ID]
		streamer := streamerStopped
		if l.Console { // its host streams it
			streamer = streamerConsole
		}
		if root != nil {
			if h, live := agentrun.LiveHolder(root, l.ID); live && l.Console {
				streamer = fmt.Sprintf("%s (pid %d)", streamerConsole, h.PID)
			} else if live {
				streamer = fmt.Sprintf("running (pid %d)", h.PID)
			}
		}
		never := !ok && streamer == streamerStopped
		if never != o.unstreamed {
			continue // never streamed from this checkout, or (--unstreamed) streamed
		}
		if never {
			cells = append(cells, []string{l.Ref, l.Modified.Local().Format("2006-01-02 15:04:05"), byteSize(l.Size)})
			continue
		}
		counts, transcript := "-", "-" // a run that has saved nothing yet
		if ok {
			counts, transcript = fmt.Sprintf("%d/%d", saved.LastSeq, saved.LastAck), transcriptStatus(saved, l.Size, l.Modified)
		}
		if l.Lacks != "" {
			transcript = l.Lacks
		}
		cells = append(cells, []string{l.Ref, l.Modified.Local().Format("2006-01-02 15:04:05"), byteSize(l.Size), streamer, counts, transcript})
	}
	header := listHeader
	if o.unstreamed {
		header = unstreamedHeader
	}
	if len(cells) == 0 {
		what := "no sessions streamed from"
		if o.unstreamed {
			what = "no unstreamed sessions in"
		}
		_, err := fmt.Fprintf(out, "%s (%s)\n", what, project.Repo)
		return writeErr(err)
	}
	if _, err = io.WriteString(out, renderList(out, header, cells)); err != nil {
		return writeErr(err)
	}
	// A session streaming now can't be started again: its run holds it.
	if o.unstreamed || slices.ContainsFunc(cells, func(c []string) bool { return c[3] == streamerStopped }) {
		fmt.Fprintln(errout, "\n"+listHint)
	}
	if !o.unstreamed && slices.ContainsFunc(cells, func(c []string) bool { return strings.HasPrefix(c[3], streamerConsole) }) {
		fmt.Fprintln(errout, consoleHint)
	}
	return nil
}

// listHint, after the list (on stderr, so the table stays the only output),
// is how to resume a listed session and stream it. list doesn't know whether
// the agent still has the session open (follow-up 115), so it says so.
const listHint = "Start streaming one: entire stream <SESSION> (quit it in its agent first)"

// consoleHint, after the list, is what a console session's ref does.
const consoleHint = "Reattach to a console session (STREAMER console): entire stream <SESSION> --console"

// changedAfter is, for a stream saved without its source position, how
// much later than its state a transcript must be written to count as
// changed since: the state is written when the stream stops (after the
// end's settle, for a run that saw the agent exit), so a later write is
// the agent's, not the stream's own.
const changedAfter = 2 * time.Second

// The STREAMER of a session no run streams now, and of one a console host
// on this machine runs (then "console (pid N)" while its host streams it).
const (
	streamerStopped = "stopped"
	streamerConsole = "console"
)

// transcriptStatus tells how much of the transcript (size bytes, last
// written modified) the server lacks: "-" when size is unknown, "all
// sent", or "<size> out of date",
// the bytes past the stream state's SourcePos (what its acked events
// cover; 0, all of them, when none is acked). A state saved without it (an
// earlier build, or the build that wrote it only on an ack) covers nothing
// when none is acked, and otherwise is "out of date", the size not told,
// when the transcript was written more than changedAfter after it. Nothing
// of the server is read: what it has kept is not told.
func transcriptStatus(s livestream.Saved, size int64, modified time.Time) string {
	if size < 0 {
		return "-" // unknown (Codex's): what is left to send can't be told
	}
	if !s.SourcePosKnown && s.LastAck == 0 {
		s.SourcePos, s.SourcePosKnown = 0, true
	}
	if s.SourcePosKnown {
		if size > s.SourcePos {
			return byteSize(size-s.SourcePos) + " " + transcriptOutOfDate
		}
		return transcriptAllSent
	}
	if !s.Written.IsZero() && modified.After(s.Written.Add(changedAfter)) {
		return transcriptOutOfDate
	}
	return transcriptAllSent
}

// The TRANSCRIPT column's values (transcriptStatus).
const (
	transcriptAllSent   = "all sent"
	transcriptOutOfDate = "out of date"
)

// listHeader is the table's header row.
var listHeader = []string{"SESSION", "LAST ACTIVITY", "SIZE", "STREAMER", "SENT/ACKED", "TRANSCRIPT"}

// unstreamedHeader is --unstreamed's: the sessions never streamed have no
// streamer, counts or unsent transcript to show.
var unstreamedHeader = listHeader[:3]

// renderList lays the rows out under header the way the entire CLI
// prints its tables (`entire org list`): no borders, columns two spaces
// apart, padded on the plain text so colour codes don't shift them, no
// trailing spaces. When the CLI would style (a terminal, no NO_COLOR, a
// TERM that takes ANSI) every cell is bright white (palette.BrightWhite),
// the header bold too: easier to read than the CLI's gray. The terminal's
// background is not asked (a terminal that doesn't answer would hold list
// for seconds), so on a light background the white is faint. Otherwise it
// is plain.
func renderList(out io.Writer, header []string, rows [][]string) string {
	styled := interactive.ShouldStyle(out)
	var cell, bold lipgloss.Style
	if styled {
		cell = lipgloss.NewRenderer(out).NewStyle().Foreground(lipgloss.Color(palette.BrightWhite))
		bold = cell.Bold(true)
	}
	widths := make([]int, len(header))
	for _, r := range append([][]string{header}, rows...) {
		for i, c := range r {
			widths[i] = max(widths[i], lipgloss.Width(c))
		}
	}
	var b strings.Builder
	write := func(r []string, style lipgloss.Style) {
		last := len(r) - 1
		for last > 0 && r[last] == "" {
			last-- // no padding or escapes for the empty cells that end a row
		}
		for i, c := range r[:last+1] {
			if i < last {
				c += strings.Repeat(" ", widths[i]-lipgloss.Width(c)+2)
			}
			if styled {
				c = style.Render(c)
			}
			b.WriteString(c)
		}
		b.WriteByte('\n')
	}
	write(header, bold)
	for _, r := range rows {
		write(r, cell)
	}
	return b.String()
}

func writeErr(err error) error {
	if err != nil {
		return fmt.Errorf("write the list: %w", err)
	}
	return nil
}

// byteSize is n bytes, readable; "-" when unknown (negative).
func byteSize(n int64) string {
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
