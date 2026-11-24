package pi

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

// NotStreaming starts every Report line that means Follow refused the
// session's file (retried on its next write); the command keeps those
// lines for its summary.
const NotStreaming = "Not streaming Pi session"

const defaultFinalFlush = 5 * time.Second

// Follow streams session s until ctx ends (the stream is stopped and stays
// open) or end is closed (once the file settled, the session is ended and
// flushed within Config.FinalFlush). The stream starts once the file and
// its header are written. A nil end never closes. It returns an error only
// when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.store == nil {
		return errors.New("pi: Follow needs a session from Expect or Locate")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("pi: %w", err)
	}
	defer func() { _ = watch.Close() }()
	folder := &trigger.Folder{Home: s.store.home, Path: []string{sessionsFolder, s.store.folder}}
	if err := watch.Watch(folder, func(name string) bool { return name == s.name }); err != nil {
		return fmt.Errorf("pi: watch the session folder: %w", err)
	}
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s, reported: map[string]bool{}}
	defer f.stop()
	f.wake()
	if f.sess == nil && !f.refused {
		f.cfg.Report("Waiting for Pi session file " + s.File)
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
				f.cfg.Report("File notifications overflowed; rechecking the Pi session file.")
			}
			f.wake()
		case <-watch.Settled():
			f.finish()
			return nil
		case err := <-watch.Errors():
			return fmt.Errorf("pi: %w", err)
		}
	}
}

type follower struct {
	ctx      context.Context
	cfg      Config
	starter  Starter
	s        Session
	reported map[string]bool
	refused  bool // the file was seen and refused

	id   string // the header's session ID, once started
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

// wake starts the stream if it isn't yet, and says the file changed.
func (f *follower) wake() {
	if f.sess == nil {
		f.start()
	}
	if f.sess != nil {
		f.sess.Changed()
	}
}

// start starts the stream once the file has its header, if the header
// names the expected session (when known) and a cwd inside the checkout.
func (f *follower) start() {
	st, name, file := f.s.store, f.s.name, f.s.File
	ok, h, err := st.present(name)
	switch {
	case errors.Is(err, ErrNotRegular):
		f.refuse(" file " + file + ": it is a symbolic link or not a regular file.")
		return
	case !ok && err == nil, errors.Is(err, errNoHeader):
		return // not (fully) written yet
	case errors.Is(err, errBadHeader):
		f.refuse(" file " + file + ": " + errBadHeader.Error() + ".")
		return
	case err != nil:
		f.refuse(" file " + file + ": " + err.Error())
		return
	case f.s.ID != "" && h.ID != f.s.ID:
		f.refuse(" file " + file + ": its header names session " + h.ID + ", not " + f.s.ID + ".")
		return
	case !newCheckout(f.cfg.Repo).contains(h.CWD):
		f.refuse(" " + h.ID + " (" + file + "): it ran in " + h.CWD + ", outside " + f.cfg.Repo + ".")
		return
	}
	started, err := f.starter.Start(f.ctx, sessionsource.Transcript{
		SessionID:  h.ID,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewPiAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
		// Pi appends to its session file, and rewrites it only in place
		// (opened "w" on a migration): never a rename over it.
		NeverReplaced: true,
		FormatTag:     formatEdits,
		Edits:         editNaming(f.cfg.Repo, h.CWD),
	})
	if err != nil {
		f.refuse(" " + h.ID + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess, f.id = started, h.ID
	f.cfg.Report("Streaming Pi session " + h.ID)
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report("Pi session file " + f.s.File + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil:
		f.cfg.Report("Pi session file " + f.s.File + " was not written; nothing was streamed.")
		return
	}
	what := "Pi session " + f.id
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, what, []sessionsource.Named{{Name: what, Session: f.sess}})
	f.cfg.Report(what + " ended")
}

func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}
