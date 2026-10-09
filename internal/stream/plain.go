package stream

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// PlainOutput prints a stream's identity, status changes and event lines
// without redrawing: for redirected output or --plain.
func PlainOutput(w io.Writer) func(*Status) {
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
