package stream

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
	"unicode"
)

// PlainOutput prints a stream's identity, status changes and event lines
// without redrawing: for redirected output or --plain.
func PlainOutput(w io.Writer) func(*Status) {
	w = safeWriter{w}
	return func(st *Status) {
		var mu sync.Mutex
		var last View
		st.OnChange(func(v View, ev *Event) {
			mu.Lock()
			defer mu.Unlock()
			ts := time.Now().Format("15:04:05")
			if ev != nil {
				fmt.Fprintf(w, "%s  %-7s %-34s %s\n", ts, ev.State, ev.Kind, oneLine(ev.Preview, 80))
				return
			}
			var changes []string
			add := func(name, old, cur string) {
				if cur != old && cur != "" {
					changes = append(changes, name+": "+cur)
				}
			}
			add("remote ID", last.RemoteID, v.RemoteID)
			add("viewer", last.Viewer, v.Viewer)
			add("stream", last.Stream, v.Stream)
			add("source", last.Source, v.Source)
			add("ACP server", last.ACP, v.ACP)
			add("ACP error", last.ACPError, v.ACPError)
			for _, t := range v.Threads {
				var was ThreadView
				for _, l := range last.Threads {
					if l.ID == t.ID {
						was = l
					}
				}
				if t.Phase != was.Phase || t.State != was.State {
					changes = append(changes, fmt.Sprintf("thread %s %s (parent %s): %s, %s", t.Path, t.ID, firstNonEmpty(t.Parent, "none"), t.Phase, t.State))
				}
			}
			add("error", last.LastError, v.LastError)
			add("stop", last.StopReason, v.StopReason)
			if last.Stream == "" { // first change: full identity
				fmt.Fprintf(w, "%s  entire stream  %s:%s\n", ts, v.Provider, v.SourceID)
				fmt.Fprintf(w, "          source ID  %s\n", v.SourceID)
			}
			for _, c := range changes {
				fmt.Fprintf(w, "%s  %s\n", ts, c)
			}
			if v.Stream == StreamStopped || v.Stream == StreamError {
				if last.Stream != v.Stream {
					fmt.Fprintf(w, "%s  forwarded %d ACP update(s), %s (HTTP-accepted, not proof of rendering); %d failed\n",
						ts, v.Sent, humanBytes(v.Bytes), v.Failed)
				}
			}
			last = v
		})
	}
}

// safeText replaces control characters, except newlines, before text from
// the observed session reaches the operator's terminal: content such as a
// fetched page or command output must not be able to send escape sequences.
func safeText(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == '\n':
			return r
		case r == '\t':
			return ' '
		case unicode.IsControl(r):
			return '\uFFFD'
		}
		return r
	}, s)
}

// safeWriter writes through safeText.
type safeWriter struct{ w io.Writer }

func (s safeWriter) Write(p []byte) (int, error) {
	if _, err := io.WriteString(s.w, safeText(string(p))); err != nil {
		return 0, err //nolint:wrapcheck // a writer passes its destination's error through
	}
	return len(p), nil
}

// oneLine flattens and shortens a preview.
func oneLine(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

func humanBytes(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%d KB", n>>10)
	}
	return fmt.Sprintf("%d B", n)
}
