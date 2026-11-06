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
	type result struct {
		name string
		err  error
	}
	results := make(chan result, len(sessions))
	for _, s := range sessions {
		go func() { results <- result{s.Name, s.Session.Flush(ctx)} }()
	}
	left := "the stream stays open"
	if len(sessions) > 1 {
		left = "streams not closed yet stay open"
	}
	for range sessions {
		select {
		case r := <-results:
			if r.err != nil {
				report(fmt.Sprintf("%s: its last events were not all sent: %v", r.name, r.err))
			}
		case <-ctx.Done():
			if parent.Err() != nil { // the caller stopped it, not the timeout
				report(fmt.Sprintf("Stopped sending the last events of %s; %s.", what, left))
			} else {
				report(fmt.Sprintf("Gave up sending the last events of %s after %v; %s.", what, timeout, left))
			}
			return
		}
	}
}
