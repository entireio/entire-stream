package codex

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/entireio/cli/transcript"
	"github.com/fsnotify/fsnotify"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// Adapted from internal/pi's follow loop (agent packages share no helpers),
// for one saved rollout in a day folder that already exists.

const (
	// formatRollout is a saved rollout's stream format tag (see formatDaemon).
	formatRollout = "codex-rollout"
	// changeDelay coalesces a burst of writes into one Changed.
	changeDelay = 250 * time.Millisecond
	// maxDecide bounds the prefix of the rollout read to decide whether it
	// takes the item path.
	maxDecide = 64 << 20
)

const rolloutWatchStopped = "codex: the file watcher stopped; restart 'entire stream'"

// FollowRollout streams the saved rollout r, started on sessions, until ctx
// ends. The stream starts once the rollout is known to take the CLI's item
// path (transcript.CodexItemRolloutDecided): until its first prompt is saved
// it waits, reporting so once. A rollout that doesn't take the item path is
// reported once and not streamed, and so is one whose first turn passes 64
// MiB undecided. Writes call Changed 250 ms after the first of a burst, and
// before the stream starts they decide again on that same debounce, so the
// prefix is read at most once per 250 ms however often Codex writes. A
// rollout removed or renamed while followed is reported once and the follow
// stops. Each step shows once Codex saves it, complete. Stopping never ends
// the session: the stream stays open for a resume. FollowRollout returns an
// error only when the file watch fails.
func FollowRollout(ctx context.Context, cfg Config, r Rollout, sessions Starter) error {
	if err := checkConfig(cfg); err != nil {
		return err
	}
	if !filepath.IsAbs(r.Path) || r.ID == "" {
		return errors.New("codex: FollowRollout needs a rollout from LocateRollout")
	}
	watcher, err := fsnotify.NewBufferedWatcher(256)
	if err != nil {
		return fmt.Errorf("codex: create filesystem watcher: %w", err)
	}
	defer func() { _ = watcher.Close() }()
	dir := filepath.Dir(r.Path)
	// Watch before reading anything, so no write is missed.
	if err := watcher.Add(dir); err != nil {
		return fmt.Errorf("codex: watch the rollout's folder (check filesystem support and open-file/watch limits): %w", err)
	}
	f := &rolloutFollower{ctx: ctx, cfg: cfg, starter: sessions, r: r, dir: dir, name: filepath.Base(r.Path)}
	defer f.stop()
	// Decide at once on what is saved already; later writes are debounced.
	if started, done := f.start(); done {
		return nil
	} else if started {
		f.schedule(time.Now())
	}
	return f.loop(watcher)
}

// rolloutFollower is FollowRollout's state, owned by its loop.
type rolloutFollower struct {
	ctx       context.Context
	cfg       Config
	starter   Starter
	r         Rollout
	dir, name string
	waiting   bool // "waiting for the first prompt" was reported
	decides   int  // times the rollout's prefix was read to decide (tests)

	sess sessionsource.Session // nil until started
	// changeAt is when the debounced reaction to writes is due (zero: none):
	// Changed once started, else deciding again.
	changeAt time.Time
}

func (f *rolloutFollower) loop(w *fsnotify.Watcher) error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		var due <-chan time.Time
		if !f.changeAt.IsZero() {
			timer.Reset(time.Until(f.changeAt))
			due = timer.C
		} else {
			timer.Stop()
		}
		select {
		case <-f.ctx.Done():
			return nil
		case event, ok := <-w.Events:
			if !ok {
				return errors.New(rolloutWatchStopped)
			}
			if f.event(event) {
				return nil
			}
		case err, ok := <-w.Errors:
			if !ok {
				return errors.New(rolloutWatchStopped)
			}
			if !errors.Is(err, fsnotify.ErrEventOverflow) {
				return fmt.Errorf("codex: the file watcher failed (no polling fallback): %w", err)
			}
			// An overflow may have hidden any change: recheck.
			f.schedule(time.Now())
		case <-due:
			if f.fire() {
				return nil
			}
		}
	}
}

// event applies a notification of the day folder; done is true when the
// follow is over. Other files in the folder are ignored, never read.
func (f *rolloutFollower) event(e fsnotify.Event) (done bool) {
	path := filepath.Clean(e.Name)
	switch {
	case path == f.dir && e.Op&(fsnotify.Remove|fsnotify.Rename) != 0:
		return f.gone()
	case path != filepath.Join(f.dir, f.name):
		return false
	case e.Op&(fsnotify.Remove|fsnotify.Rename) != 0:
		return f.gone()
	case e.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Chmod) != 0:
		f.schedule(time.Now())
	}
	return false
}

// gone reports that the rollout was removed or renamed; the follow stops.
func (f *rolloutFollower) gone() bool {
	f.cfg.report(fmt.Sprintf("Codex session %s: its saved file %s was removed or renamed (Codex compresses inactive sessions); stopped streaming, the stream stays open.", f.r.ID, f.r.Path))
	return true
}

// schedule reacts to a write of the rollout: one reaction (fire) after
// changeDelay, never pushed back by later writes, so a burst of writes, or
// a long first turn written many times a second, is read at most once per
// changeDelay.
func (f *rolloutFollower) schedule(now time.Time) {
	if f.changeAt.IsZero() {
		f.changeAt = now.Add(changeDelay)
	}
}

// fire is the debounced reaction: Changed once the stream started, else
// deciding again whether it can (done when it never will). A stream that
// starts here reads the file from its start.
func (f *rolloutFollower) fire() (done bool) {
	f.changeAt = time.Time{}
	if f.sess != nil {
		f.sess.Changed()
		return false
	}
	started, done := f.start()
	if started {
		f.sess.Changed()
	}
	return done
}

// start starts the stream once the rollout is decided to take the item
// path. done is true when it never will (refused, reported once).
func (f *rolloutFollower) start() (started, done bool) {
	item, decided, err := f.decide()
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, f.gone()
	case err != nil:
		f.cfg.report(fmt.Sprintf("Not streaming Codex session %s: %v", f.r.ID, err))
		return false, true
	case !decided:
		if !f.waiting {
			f.waiting = true
			f.cfg.report(fmt.Sprintf("Codex session %s: waiting for the session's first prompt to be saved", f.r.ID))
		}
		return false, false
	case !item:
		f.cfg.report(fmt.Sprintf("Not streaming Codex session %s: this session's file isn't in a format the stream can follow (a Codex version that doesn't save prompts as items)", f.r.ID))
		return false, true
	}
	dir, name := f.dir, f.name
	tr := sessionsource.Transcript{
		SessionID:  f.r.ID,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewCodexRolloutAdapter() },
		Open:       func() (*os.File, error) { return openRollout(dir, name) },
		// The daemon log streams this session from another source.
		FormatTag: formatRollout,
	}
	sess, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.cfg.report(fmt.Sprintf("Not streaming Codex session %s: cannot start its stream: %v", f.r.ID, err))
		return false, true
	}
	f.sess = sess
	f.cfg.report("Streaming Codex session " + f.r.ID)
	return true, false
}

// decide reads the rollout's prefix, at most maxDecide bytes, and decides
// whether it takes the item path.
func (f *rolloutFollower) decide() (item, decided bool, err error) {
	f.decides++
	file, err := openRollout(f.dir, f.name)
	if err != nil {
		if _, statErr := os.Lstat(f.r.Path); errors.Is(statErr, fs.ErrNotExist) {
			return false, false, fs.ErrNotExist
		}
		return false, false, err
	}
	defer file.Close()
	prefix, err := io.ReadAll(io.LimitReader(file, maxDecide+1))
	if err != nil {
		return false, false, fmt.Errorf("read %s: %w", f.r.Path, err)
	}
	item, decided = transcript.CodexItemRolloutDecided(prefix)
	if !decided && len(prefix) > maxDecide {
		return false, false, fmt.Errorf("the session's first turn is too large to decide (over %d MiB)", maxDecide>>20)
	}
	return item, decided, nil
}

// stop stops the stream if it started, leaving it open.
func (f *rolloutFollower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
