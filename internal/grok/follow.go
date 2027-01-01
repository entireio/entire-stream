package grok

import (
	"context"
	"errors"
	"fmt"
	"os"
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
// session's file (retried on its next write); the command keeps those lines
// for its summary.
const NotStreaming = "Not streaming Grok session"

// Follow streams session s until ctx ends (the stream is stopped and stays
// open) or end is closed (once the file settled, the session is ended and
// flushed within Config.FinalFlush). The stream starts once Grok has written
// the file. A nil end never closes. It returns an error only when the file
// watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.place.home == "" {
		return errors.New("grok: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("grok: %w", err)
	}
	defer func() { _ = watch.Close() }()
	folder := &trigger.Folder{Home: s.place.home, Path: s.place.parts}
	if err := watch.Watch(folder, func(n string) bool { return n == s.name }); err != nil {
		return fmt.Errorf("grok: watch the session's folder: %w", err)
	}
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s}
	defer f.stop()
	f.wake()
	if f.sess == nil && f.refusal == "" {
		f.cfg.Report("Waiting for Grok session file " + s.File)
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
				f.cfg.Report("File notifications overflowed; rechecking the Grok session file.")
			}
			f.wake()
		case <-watch.Settled():
			f.finish()
			return nil
		case err := <-watch.Errors():
			return fmt.Errorf("grok: %w", err)
		}
	}
}

type follower struct {
	ctx     context.Context
	cfg     Config
	starter Starter
	s       Session
	refusal string // the last reason the file was refused, once it was

	sess sessionsource.Session
}

// wake starts the stream if it isn't yet, and says the file changed.
func (f *follower) wake() {
	if f.sess == nil {
		if err := f.start(); err != nil && err.Error() != f.refusal {
			f.refusal = err.Error()
			f.cfg.Report(NotStreaming + " " + f.s.ID + ": " + f.refusal)
		}
	}
	if f.sess != nil {
		f.sess.Changed()
	}
}

// start starts the stream once the file exists.
func (f *follower) start() error {
	if _, ok, err := f.s.place.stat(f.s.name); err != nil || !ok {
		return err
	}
	started, err := f.starter.Start(f.ctx, f.transcript())
	if err != nil {
		return fmt.Errorf("cannot start its stream: %w", err)
	}
	f.sess = started
	f.cfg.Report("Streaming Grok session " + f.s.ID)
	return nil
}

// transcript is how the session's file is read.
func (f *follower) transcript() sessionsource.Transcript {
	t := sessionsource.Transcript{
		SessionID: f.s.ID,
		Agent:     AgentName,
		CWD:       f.cfg.Repo,
		Open:      func() (*os.File, error) { return f.s.place.openRead(f.s.name) },
	}
	if f.s.grok2 {
		t.NewAdapter = func() sessionsource.Adapter { return transcript.NewCursorAdapter() }
		// A session taken over from Grok 1 may have a stream of its old file.
		t.FormatTag = "grok2"
		t.RewritesInPlace, t.Unfinished = true, unfinished
		return t // no Edits: a Grok 2 transcript has no tool results
	}
	t.NewAdapter = func() sessionsource.Adapter { return transcript.NewGrokAdapter() }
	t.Edits = &sessionsource.EditNaming{
		Tools:        map[string][]string{"search_replace": {"file_path"}, "write": {"file_path"}},
		Root:         f.cfg.Repo,
		RootResolved: resolved(f.cfg.Repo),
		WorkDir:      resolved(f.s.CWD),
	}
	return t
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	name := "Grok session " + f.s.ID
	switch {
	case f.sess == nil && f.refusal != "":
		f.cfg.Report(name + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report(name + " was not written (" + f.s.File + "); nothing was streamed.")
		return
	}
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, name, []sessionsource.Named{{Name: name, Session: f.sess}})
	f.cfg.Report(name + " ended")
}

// stop stops the stream if it started (ended or not).
func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
