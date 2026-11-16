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
	"github.com/entireio/entire-stream/internal/stream/pi"
)

const listUsage = "entire stream list"

// listAbout describes `entire stream list` in its -h.
const listAbout = `Lists the Claude, Pi, Droid, Cursor and Codex sessions streamed from this
checkout (at some time, or now), newest first, as claude:<session-id>,
pi:<session-id>, droid:<session-id>, cursor:<session-id> and
codex:<session-id>. Codex's come from its saved session files
($CODEX_HOME, else ~/.codex); their size isn't shown.
`

// listFlags is `entire stream list`'s flag set: it has no flags (it needs
// no credentials, so no --context), only -h.
func listFlags(errout io.Writer) *flag.FlagSet {
	return agentrun.NewFlagSet("entire stream list", listUsage, listAbout, errout)
}

// runList is `entire stream list`: the checkout's Claude, Pi, Droid, Cursor
// and Codex sessions that were streamed from it (its stream state has
// them) or are streaming now, newest first, as references attach accepts.
// A session never streamed from the checkout is left out. It needs no
// credentials, writes nothing and runs nothing of Codex. If an agent's
// sessions can't be listed, it says so and lists the others'.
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
	}{{"Claude", claude.List}, {"Pi", pi.List}, {"Droid", droid.List}, {"Cursor", cursor.List}, {"Codex", func(repo string) ([]agentrun.Listed, error) {
		return codex.List(ctx, repo, func(msg string) { fmt.Fprintln(errout, msg) })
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
		_, err := fmt.Fprintf(out, "no Claude, Pi, Droid, Cursor or Codex sessions in this checkout (%s)\n", project.Repo)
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
		if root != nil {
			if h, live := agentrun.LiveHolder(root, l.ID); live {
				streamer = fmt.Sprintf("running (pid %d)", h.PID)
			}
		}
		if !ok && streamer == streamerStopped {
			continue // never streamed from this checkout
		}
		counts, transcript := "-", "-" // a run that has saved nothing yet
		if ok {
			counts, transcript = fmt.Sprintf("%d/%d", saved.LastSeq, saved.LastAck), transcriptStatus(saved, l.Size, l.Modified)
		}
		cells = append(cells, []string{l.Ref, l.Modified.Local().Format("2006-01-02 15:04:05"), byteSize(l.Size), streamer, counts, transcript})
	}
	if len(cells) == 0 {
		_, err := fmt.Fprintf(out, "no sessions streamed from (%s)\n", project.Repo)
		return writeErr(err)
	}
	_, err = io.WriteString(out, renderList(out, cells))
	return writeErr(err)
}

// changedAfter is, for a stream saved without its source position, how
// much later than its state a transcript must be written to count as
// changed since: the state is written when the stream stops (after the
// end's settle, for a run that saw the agent exit), so a later write is
// the agent's, not the stream's own.
const changedAfter = 2 * time.Second

// streamerStopped is the STREAMER of a session no run streams now.
const streamerStopped = "stopped"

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

// renderList lays the rows out under listHeader the way the entire CLI
// prints its tables (`entire org list`): no borders, columns two spaces
// apart, padded on the plain text so colour codes don't shift them, no
// trailing spaces. When the CLI would style (a terminal, no NO_COLOR, a
// TERM that takes ANSI) every cell is bright white (palette.BrightWhite),
// the header bold too: easier to read than the CLI's gray. The terminal's
// background is not asked (a terminal that doesn't answer would hold list
// for seconds), so on a light background the white is faint. Otherwise it
// is plain.
func renderList(out io.Writer, rows [][]string) string {
	styled := interactive.ShouldStyle(out)
	var cell, header lipgloss.Style
	if styled {
		cell = lipgloss.NewRenderer(out).NewStyle().Foreground(lipgloss.Color(palette.BrightWhite))
		header = cell.Bold(true)
	}
	widths := make([]int, len(listHeader))
	for _, r := range append([][]string{listHeader}, rows...) {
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
	write(listHeader, header)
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
