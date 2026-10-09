package stream

// The status screen: one redrawn screen per stream. Long IDs and URLs wrap instead of being cut so
// they can be copied; after the screen closes the identity is printed again.

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/term"
)

// RunScreen runs a stream with the live status screen until the operator
// quits. [s] stops streaming and keeps the final state on screen; [q] or
// Ctrl-C stops and exits.
func RunScreen(ctx context.Context, opts Options) error {
	fd := int(os.Stdin.Fd())
	old, err := term.MakeRaw(fd)
	if err != nil {
		return Run(ctx, opts, PlainOutput(os.Stdout))
	}
	out := os.Stdout
	fmt.Fprint(out, "\x1b[?1049h\x1b[?25l") // alternate screen, hide cursor
	var restored sync.Once
	restore := func() {
		restored.Do(func() {
			fmt.Fprint(out, "\x1b[?25h\x1b[?1049l")
			if err := term.Restore(fd, old); err != nil {
				fmt.Fprintln(os.Stderr, "entire-stream: restore the terminal:", err)
			}
		})
	}
	defer restore() // every exit path leaves the terminal usable

	runCtx, stopRun := context.WithCancel(ctx)
	defer stopRun()
	ready := make(chan *Status, 1)
	done := make(chan error, 1)
	go func() { done <- Run(runCtx, opts, func(s *Status) { ready <- s }) }()
	st := <-ready

	keys := make(chan byte, 8)
	go func() {
		b := make([]byte, 1)
		for {
			if n, err := os.Stdin.Read(b); err != nil || n == 0 {
				close(keys)
				return
			}
			keys <- b[0]
		}
	}()

	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	var (
		result   error
		finished bool
		quitting bool
	)
	draw := func() { drawStatus(out, st.Snapshot(), finished) }
	draw()
	// A consumed channel is set to nil so a closed one cannot spin the loop.
	cancelled := ctx.Done()
loop:
	for {
		select {
		case <-tick.C:
			draw()
		case k, ok := <-keys:
			switch {
			case !ok: // stdin closed
				keys = nil
				stopRun()
				quitting = true
			case k == 's' || k == 'S':
				stopRun()
			case k == 'q' || k == 'Q' || k == 3: // 3: Ctrl-C in raw mode
				stopRun()
				quitting = true
			}
			if quitting && finished {
				break loop
			}
			draw()
		case err := <-done:
			finished, result = true, err
			draw()
			if quitting {
				break loop
			}
		case <-cancelled: // SIGTERM/SIGINT: stop and exit, finished or not
			cancelled = nil
			stopRun()
			quitting = true
			if finished {
				break loop
			}
		}
	}
	restore()
	v := st.Snapshot()
	summary := safeWriter{out}
	fmt.Fprintf(summary, "entire stream %s:%s — %s\n  source ID  %s\n  remote ID  %s\n  viewer     %s\n  forwarded  %d ACP update(s), %s, %d failed (accepted over HTTP, not proof of rendering)\n",
		v.Provider, v.SourceID, v.Stream, v.SourceID, firstNonEmpty(v.RemoteID, "none"), firstNonEmpty(v.Viewer, "none"), v.Sent, humanBytes(v.Bytes), v.Failed)
	for _, t := range v.Threads {
		fmt.Fprintf(summary, "  thread     %s %s — %s, %s, %d update(s)\n", t.Path, t.ID, t.Phase, t.State, t.Sent)
	}
	if v.LastError != "" {
		fmt.Fprintf(summary, "  error      %s\n", v.LastError)
	}
	return result
}

// drawStatus renders one frame of the status screen.
func drawStatus(out io.Writer, v View, finished bool) {
	w := width()
	var b strings.Builder
	b.WriteString("\x1b[H\x1b[2J")
	lines := []string{}
	add := func(s string) { lines = append(lines, safeText(s)) }
	field := func(label, value string) {
		for i, l := range wrap(value, w-13) {
			if i == 0 {
				add(fmt.Sprintf("%-13s%s", label, l))
			} else {
				add(strings.Repeat(" ", 13) + l)
			}
		}
	}
	pair := func(label, a, b string) {
		if utf8.RuneCountInString(a) < 28 && 13+28+utf8.RuneCountInString(b) <= w {
			field(label, fmt.Sprintf("%-28s%s", a, b))
		} else {
			field(label, a)
			field("", b)
		}
	}
	for _, l := range wrap(fmt.Sprintf("entire stream   %s:%s   %s", v.Provider, v.SourceID, v.Cwd), w) {
		add(l)
	}
	add("")
	prov := providerName(v.Provider)
	if v.SourceVersion != "" {
		prov += " (" + v.SourceVersion + ")"
	}
	field("Provider", prov)
	field("Source ID", v.SourceID)
	field("Remote ID", firstNonEmpty(v.RemoteID, "pending"))
	running := "Running " + clock(time.Since(v.Started))
	if v.Stream == StreamStopped || v.Stream == StreamError {
		running = firstNonEmpty(v.StopReason, "ended")
	}
	pair("Stream", v.Stream, running)
	pair("Source", v.Source, "Last event "+ago(v.LastSourceAt))
	pair("ACP server", v.ACP, v.Server)
	field("Forwarding", fmt.Sprintf("%d ACP updates accepted · %d pending · %d failed", v.Sent, v.Pending, v.Failed))
	pair("Last send", ago(v.LastSend), humanBytes(v.Bytes)+" sent")
	field("Viewer", firstNonEmpty(v.Viewer, "pending"))
	if v.LastError != "" {
		field("Error", v.LastError)
	}
	if v.ACPError != "" && v.ACPError != v.LastError {
		field("ACP error", v.ACPError)
	}
	add("")
	add(fmt.Sprintf("Threads (%d): root and subagents", len(v.Threads)))
	for _, t := range v.Threads {
		head := t.Path + "  " + t.ID
		if t.Parent != "" {
			head += "  ← " + t.Parent
		}
		for _, l := range wrap(head, w-2) {
			add("  " + l)
		}
		add(truncate(fmt.Sprintf("      %-26s %-22s %d updates, last event %s", t.Phase, firstNonEmpty(t.State, "?"), t.Sent, ago(t.LastEvent)), w))
	}
	add("")
	for _, e := range v.Recent {
		l := fmt.Sprintf("%s  %-7s %-30s %s", e.Time.Format("15:04:05"), e.State, e.Kind, oneLine(e.Preview, w))
		add(truncate(l, w))
	}
	add("")
	add("Counts are ACP updates accepted over HTTP, not chat messages or proof of rendering. Check the viewer.")
	if finished {
		add("[q] Exit")
	} else {
		add("[s] Stop streaming   [q / Ctrl-C] Stop and exit")
	}
	for i, l := range lines {
		if i > 0 {
			b.WriteString("\r\n")
		}
		b.WriteString(l)
	}
	_, _ = io.WriteString(out, b.String()) //nolint:errcheck // a lost frame is redrawn on the next tick
}

func providerName(p string) string {
	switch p {
	case providerCodex:
		return "Codex"
	case providerClaude:
		return "Claude Code"
	}
	return p
}

func clock(d time.Duration) string {
	d = d.Round(time.Second)
	return fmt.Sprintf("%02d:%02d", int(d.Minutes()), int(d.Seconds())%60)
}

func width() int {
	if w, _, err := term.GetSize(int(os.Stdout.Fd())); err == nil && w > 20 {
		return w
	}
	return 80
}

// wrap splits s into lines of at most n runes, never dropping text.
func wrap(s string, n int) []string {
	if n < 10 {
		n = 10
	}
	var out []string
	r := []rune(s)
	for len(r) > n {
		out = append(out, string(r[:n]))
		r = r[n:]
	}
	return append(out, string(r))
}

func truncate(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n-1]) + "…"
}
