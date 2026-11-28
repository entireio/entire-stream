package sessionsource

import (
	"context"
	"fmt"
	"time"
)

// Named is a session with the name its reports use ("Pi session <id>").
type Named struct {
	Name    string
	Session Session
}

// End ends every session (session.close) and flushes them concurrently
// within timeout, reporting what was not sent. what names them all in the
// report of a flush cut short. It returns by the timeout even if a flush
// doesn't; the caller still stops the sessions.
func End(ctx context.Context, timeout time.Duration, report func(string), what string, sessions []Named) {
	if len(sessions) == 0 {
		return
	}
	for _, s := range sessions {
		s.Session.Ended()
	}
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	results := make(chan flushResult, len(sessions))
	for _, s := range sessions {
		go func() { results <- flushResult{s.Name, s.Session.Flush(ctx)} }()
	}
	left := "the stream stays open"
	if len(sessions) > 1 {
		left = "streams not closed yet stay open"
	}
	waitFlushes(ctx, parent, timeout, results, len(sessions), report, what, left)
}

// flushResult is one session's flush: its name and error.
type flushResult struct {
	name string
	err  error
}

// waitFlushes reports n flushes' results from results until ctx (End's,
// with its timeout, under parent) ends: a flush that failed of its own
// with its error; one stopped because ctx ended (its result may come
// before Done is picked) as the end itself, once: stopped when parent
// ended, else given up after timeout.
func waitFlushes(ctx, parent context.Context, timeout time.Duration, results <-chan flushResult, n int, report func(string), what, left string) {
	ended := func() {
		if parent.Err() != nil { // the caller stopped it, not the timeout
			report(fmt.Sprintf("Stopped sending the last events of %s; %s.", what, left))
		} else {
			report(fmt.Sprintf("Gave up sending the last events of %s after %v; %s.", what, timeout, left))
		}
	}
	for range n {
		select {
		case r := <-results:
			if r.err != nil && ctx.Err() != nil {
				ended()
				return
			}
			if r.err != nil {
				report(fmt.Sprintf("%s: its last events were not all sent: %v", r.name, r.err))
			}
		case <-ctx.Done():
			ended()
			return
		}
	}
}
