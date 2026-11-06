package cursor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const defaultFinalFlush = 5 * time.Second

// NotStreaming starts every Report line that means Follow refused the
// session's transcript (retried on its next write); the command keeps those
// lines for its summary.
const NotStreaming = "Not streaming Cursor session"

// Follow streams session s until ctx ends (the stream is stopped and stays
// open) or end is closed (once the transcript settled, the session is ended
// and flushed within Config.FinalFlush). The stream starts once the
// transcript exists (Cursor writes it at the first step after the first
// prompt). Cursor rewrites it in place at each turn's start, which
// sessionsource replays (RewritesInPlace).
//
// Follow only ever streams s.ID: a new session (Expect) is watched for at
// its own folder. Another session that appears meanwhile (another
// cursor-agent in the folder, an older chat resumed there, the IDE's agent,
// or Cursor naming its session itself) is never taken; should cursor-agent
// exit without writing s.ID's transcript, the end report names the new
// ones. A nil end never closes. It returns an error only when the file
// watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.folder == "" {
		return errors.New("cursor: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("cursor: %w", err)
	}
	defer func() { _ = watch.Close() }()
	place := sessionPlace(cfg, s.folder, s.ID)
	name := s.ID + ".jsonl"
	if err := watch.Watch(&trigger.Folder{Home: place.base, Path: place.parts}, func(n string) bool { return n == name }); err != nil {
		return fmt.Errorf("cursor: watch the session's transcript folder: %w", err)
	}
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s, reported: map[string]bool{}}
	defer f.stop()
	f.wake()
	if f.sess == nil && !f.refused {
		f.cfg.Report("Waiting for Cursor session transcript " + s.File)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end = nil
			f.wake()
			watch.Settle()
		case ev := <-watch.Events():
			if ev.Folder == nil {
				f.cfg.Report("File notifications overflowed; rechecking the Cursor session transcript.")
			}
			f.wake()
		case <-watch.Settled():
			f.finish()
			return nil
		case err := <-watch.Errors():
			return fmt.Errorf("cursor: %w", err)
		}
	}
}

type follower struct {
	ctx      context.Context
	cfg      Config
	starter  Starter
	s        Session
	reported map[string]bool
	refused  bool // the transcript was seen and refused

	sess sessionsource.Session
}

// reportOnce reports msg the first time it is seen (bounded).
func (f *follower) reportOnce(msg string) {
	if f.reported[msg] {
		return
	}
	if len(f.reported) >= 256 {
		clear(f.reported)
	}
	f.reported[msg] = true
	f.cfg.Report(msg)
}

func (f *follower) refuse(msg string) {
	f.refused = true
	f.reportOnce(NotStreaming + msg)
}

// wake starts the stream if it isn't yet, and says the transcript changed.
func (f *follower) wake() {
	if f.sess == nil {
		f.start()
	}
	if f.sess != nil {
		f.sess.Changed()
	}
}

// start starts the stream once the transcript exists. A failure is reported
// once and retried on the transcript's next write.
func (f *follower) start() {
	id := f.s.ID
	folder, name, file := sessionPlace(f.cfg, f.s.folder, id), id+".jsonl", f.s.File
	_, ok, err := folder.stat(name)
	switch {
	case errors.Is(err, ErrNotRegular):
		f.refuse(" " + id + " (" + file + "): it is a symbolic link or not a regular file.")
		return
	case err != nil:
		f.refuse(" " + id + " (" + file + "): " + err.Error())
		return
	case !ok:
		return // not written yet
	}
	tr := sessionsource.Transcript{
		SessionID:  id,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewCursorAdapter() },
		Open:       func() (*os.File, error) { return folder.openRead(name) },
		// Cursor truncates and rewrites the transcript at each turn's start.
		RewritesInPlace: true,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + id + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess = started
	f.cfg.Report("Streaming Cursor session " + id)
}

// finish ends and flushes the session, or says why there is none (naming
// the new sessions that appeared instead of it).
func (f *follower) finish() {
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report("Cursor session " + f.s.ID + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report("Cursor session " + f.s.ID + " wrote no transcript (" + f.s.File + "); nothing was streamed.")
		if others := f.others(); len(others) > 0 {
			if len(others) > 3 {
				others = append(others[:3], fmt.Sprintf("and %d more", len(others)-3))
			}
			f.cfg.Report(fmt.Sprintf("New Cursor sessions appeared in %s and were not streamed (entire stream follows only the session it launched): %s", transcriptsPlace(f.cfg, f.s.folder).dir, strings.Join(others, ", ")))
		}
		return
	}
	what := "Cursor session " + f.s.ID
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, what, []sessionsource.Named{{Name: what, Session: f.sess}})
	f.cfg.Report(what + " ended")
}

// others is, for a new session (Expect), the session folders other than
// its own that appeared in the transcripts folder since: never streamed.
func (f *follower) others() []string {
	if f.s.known == nil {
		return nil
	}
	names, err := transcriptsPlace(f.cfg, f.s.folder).dirs(maxKnown)
	if err != nil {
		return nil
	}
	return slices.DeleteFunc(names, func(n string) bool { return f.s.known[n] || n == f.s.ID || !ValidID(n) })
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
