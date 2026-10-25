package codex

// Finding a new session's thread: Codex can't be told a new session's ID,
// so the thread is recognised among those the daemon starts after launch.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"time"
)

// methodThreadStarted announces a new thread, to every client.
const methodThreadStarted = "thread/started"

// errEnded: the session's end came before its thread was found.
var errEnded = errors.New("codex ended before its session was found")

// rpcTimeout bounds each request Follow and discovery send.
const rpcTimeout = 10 * time.Second

// discoverTiming is how long the first candidate waits for a second, and
// how often the loaded list is polled.
type discoverTiming struct{ window, poll time.Duration }

// defaultDiscoverTiming: a 2 s window, polls every 500 ms.
var defaultDiscoverTiming = discoverTiming{window: 2 * time.Second, poll: 500 * time.Millisecond}

// discovery judges candidate threads for a new session. Its first
// candidate is chosen once the window has passed without a second; two in
// the window are ambiguous; a later one is reported once and not followed.
type discovery struct {
	dir      string          // the launch folder, resolved
	since    int64           // launch time, Unix seconds (floored)
	snapshot map[string]bool // loaded before launch
	window   time.Duration
	report   func(string)

	judged  map[string]bool // threads already considered (each reported at most once)
	first   Thread
	firstAt time.Time
	second  Thread
	chosen  string
}

func newDiscovery(cfg Config, s *Session, window time.Duration) *discovery {
	return &discovery{
		dir: resolve(s.Dir), since: s.launchedAt.Unix(), snapshot: s.snapshot, window: window,
		report: cfg.report, judged: map[string]bool{},
	}
}

// candidate reports whether th may be the session's thread: a user's
// (thread/started says "user"; a null source is accepted), not ephemeral
// (Codex's title thread is), not a subagent's, in the launch folder,
// created at or after launch, and not loaded before it.
func (d *discovery) candidate(th Thread) bool {
	return validID(th.ID) && (th.ThreadSource == "user" || th.ThreadSource == "") &&
		!th.Ephemeral && !th.subagent() && !d.snapshot[th.ID] &&
		th.CreatedAt >= d.since && resolve(th.CWD) == d.dir
}

// consider judges th (from thread/started, or a loaded thread read) seen
// at at: a notification's arrival, not when it is handled, so the window
// is judged on when threads appeared.
func (d *discovery) consider(th Thread, at time.Time) {
	if d.judged[th.ID] || !d.candidate(th) {
		return
	}
	d.judged[th.ID] = true
	if d.chosen == "" && d.first.ID != "" && d.second.ID == "" && at.Sub(d.firstAt) >= d.window {
		d.chosen = d.first.ID // the window passed before th appeared
	}
	switch {
	case d.chosen != "":
		d.report(fmt.Sprintf("Codex started another session in this folder (%s): only %s is streamed", th.ID, d.chosen))
	case d.first.ID == "":
		d.first, d.firstAt = th, at
	case d.second.ID == "":
		d.second = th
	}
}

// decide is the outcome so far: the chosen thread, ErrAmbiguous, or
// neither (ok false) while waiting. The caller has judged every
// notification that arrived before now.
func (d *discovery) decide(now time.Time) (Thread, bool, error) {
	switch {
	case d.second.ID != "":
		return Thread{}, true, fmt.Errorf("%w (%s and %s): neither is streamed", ErrAmbiguous, d.first.ID, d.second.ID)
	case d.chosen != "":
		return d.first, true, nil
	case d.first.ID != "" && now.Sub(d.firstAt) >= d.window:
		d.chosen = d.first.ID
		return d.first, true, nil
	}
	return Thread{}, false, nil
}

// discoverWith finds a new session's thread (s from Expect): from the
// thread/started notifications queued on s's connection and, as the
// fallback, from the loaded list polled and judged once thread/read
// succeeds. It returns the discovery, to judge later threads with. end
// closing first gives errEnded. (Follow passes defaultDiscoverTiming.)
func discoverWith(ctx context.Context, cfg Config, s *Session, end <-chan struct{}, timing discoverTiming) (Thread, *discovery, error) {
	d := newDiscovery(cfg, s, timing.window)
	poll := time.NewTicker(timing.poll)
	defer poll.Stop()
	for {
		// Judge what has arrived (without waiting), then decide: a second
		// thread queued while a poll ran is never missed.
		now := time.Now()
		d.notifications(s.conn.notifications())
		if th, ok, err := d.decide(now); ok {
			return th, d, err
		}
		select {
		case <-ctx.Done():
			return Thread{}, d, fmt.Errorf("find the Codex session: %w", ctx.Err())
		case <-end:
			return Thread{}, d, errEnded
		case <-s.conn.done():
			return Thread{}, d, fmt.Errorf("find the Codex session: %w", s.conn.err())
		case <-s.conn.notified():
			d.notifications(s.conn.notifications())
		case <-poll.C:
			if err := d.pollLoaded(ctx, s.conn); err != nil {
				return Thread{}, d, err
			}
		}
	}
}

// notifications judges the threads that queued thread/started announces.
func (d *discovery) notifications(ns []notification) {
	for _, n := range ns {
		if th, ok := startedThread(n); ok {
			d.consider(th, n.at)
		}
	}
}

// pollLoaded judges loaded threads not loaded before launch nor judged
// yet, once they can be read; each is read until a read succeeds.
func (d *discovery) pollLoaded(ctx context.Context, c *conn) error {
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	ids, err := loadedThreads(rctx, c)
	cancel()
	if err != nil {
		return fmt.Errorf("find the Codex session: %w", err)
	}
	for _, id := range ids {
		if d.snapshot[id] || d.judged[id] {
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		th, err := readThread(rctx, c, id)
		cancel()
		if err == nil { // unreadable yet: next poll
			d.consider(th, time.Now())
			d.judged[id] = true
		}
	}
	return nil
}

// startedThread is a thread/started notification's thread.
func startedThread(n notification) (Thread, bool) {
	if n.Method != methodThreadStarted {
		return Thread{}, false
	}
	var p struct {
		Thread Thread `json:"thread"`
	}
	if json.Unmarshal(n.Params, &p) != nil || p.Thread.ID == "" {
		return Thread{}, false
	}
	return p.Thread, true
}

// resolve is path cleaned, with its links resolved when it exists.
func resolve(path string) string {
	path = filepath.Clean(path)
	if r, err := filepath.EvalSymlinks(path); err == nil {
		return r
	}
	return path
}
