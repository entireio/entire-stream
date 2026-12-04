package droid

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/trigger"
)

// Starter starts a transcript stream; *sessionsource.Starter satisfies it.
type Starter interface {
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}

var _ Starter = (*sessionsource.Starter)(nil)

const (
	defaultFinalFlush = 5 * time.Second
	// maxIgnored bounds the new files remembered as not the session.
	maxIgnored = 1 << 12
)

// NotStreaming starts every Report line that means Follow refused the
// session's file (retried on its next write) or could not tell which new
// file is the session; the command keeps those lines for its summary.
const NotStreaming = "Not streaming Droid session"

// Follow streams session s until ctx ends (the stream is stopped and stays
// open) or end is closed (once the file settled, the session is ended and
// flushed within Config.FinalFlush). For a session from Expect it first
// finds the file: the one new file of the folder whose complete header is
// not a Worker's and names s.Dir; two at once are both refused. Droid
// rewrites its file in place, so the Transcript sets RewritesInPlace. A nil
// end never closes. It returns an error only when the file watch fails.
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error {
	if s.store == nil {
		return errors.New("droid: Follow needs a session from Expect, Locate or Latest")
	}
	if cfg.Report == nil {
		cfg.Report = func(string) {}
	}
	if cfg.FinalFlush <= 0 {
		cfg.FinalFlush = defaultFinalFlush
	}
	f := &follower{ctx: ctx, cfg: cfg, starter: sessions, s: s, reported: map[string]bool{}, ignored: map[string]string{}, unread: map[string]string{}}
	defer f.stop()
	if s.name == "" && f.overBound() {
		// Refused for good, as discover would at its first look, and not
		// watched: a watch on macOS (kqueue) holds a descriptor for each
		// entry of the folder, and would run out of them first.
		select {
		case <-ctx.Done():
		case <-end:
			f.finish()
		}
		return nil
	}
	watch, err := trigger.NewFileWatch(trigger.Options{})
	if err != nil {
		return fmt.Errorf("droid: %w", err)
	}
	defer func() { _ = watch.Close() }()
	// Every file of the folder while the session's isn't known, then only it.
	folder := &trigger.Folder{Home: s.store.home, Path: []string{sessionsFolder, s.store.folder}}
	if err := watch.Watch(folder, s.match()); err != nil {
		return fmt.Errorf("droid: watch the session folder: %w", err)
	}
	known := s.name != ""
	narrow := func() error {
		if known || f.s.name == "" {
			return nil
		}
		known = true
		if err := watch.Watch(folder, f.s.match()); err != nil {
			return fmt.Errorf("droid: watch the session file: %w", err)
		}
		return nil
	}
	f.wake("")
	if f.sess == nil && !f.refused {
		if s.name == "" {
			f.cfg.Report("Waiting for the new Droid session's file in " + s.store.dir)
		} else {
			f.cfg.Report("Waiting for Droid session file " + s.File)
		}
	}
	if err := narrow(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-end:
			end = nil
			f.wake("")
			watch.Settle()
		case ev := <-watch.Events():
			if ev.Folder == nil {
				f.cfg.Report("File notifications overflowed; rechecking the Droid session file.")
			}
			f.wake(ev.Name)
		case <-watch.Settled():
			f.finish()
			return nil
		case err := <-watch.Errors():
			return fmt.Errorf("droid: %w", err)
		}
		if err := narrow(); err != nil {
			return err
		}
	}
}

// match picks every file while the session's isn't known, else only it.
func (s Session) match() func(string) bool {
	if s.name == "" {
		return nil
	}
	name := s.name
	return func(n string) bool { return n == name }
}

type follower struct {
	ctx      context.Context
	cfg      Config
	starter  Starter
	s        Session // name and File are set once a new session's file is found
	reported map[string]bool
	refused  bool // the file was seen and refused
	// ignored: new files that are not the session, with why; never read
	// again. unread: new files whose header could not be read, with why;
	// read again on their next write.
	ignored, unread map[string]string
	// ambiguous: two new session files appeared at once, or the folder grew
	// past maxFolderFiles; nothing is streamed.
	ambiguous bool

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

// wake reacts to a change of file name ("" for the folder): it starts the
// stream if it isn't yet, and says the file changed. Once the session's
// file is known, other files are ignored.
func (f *follower) wake(name string) {
	if name != "" && f.s.name != "" && name != f.s.name {
		return
	}
	if f.sess == nil {
		f.start()
	}
	if f.sess != nil {
		f.sess.Changed()
	}
}

// overBound refuses the folder for good (refuseOverBound) when it already
// holds more than maxFolderFiles entries.
func (f *follower) overBound() bool {
	entries, err := f.s.store.readDir()
	if err != nil || len(entries) <= maxFolderFiles {
		return false // a folder that can't be listed yet is discover's to report
	}
	f.refuseOverBound()
	return true
}

// refuseOverBound refuses, for good, a folder grown past maxFolderFiles:
// its listing is cut, so the new session's file can't be told from the
// others.
func (f *follower) refuseOverBound() {
	f.ambiguous = true
	f.refuse(fmt.Sprintf(": %s has more than %d entries, so the new session's file can't be found in it.", f.s.store.dir, maxFolderFiles))
}

// discover looks for a new session's file among the folder's new files and
// sets s's name and File when exactly one is it; two or more are refused
// for good. Each other new file is reported once with why it isn't.
func (f *follower) discover() bool {
	if f.ambiguous {
		return false
	}
	st := f.s.store
	entries, err := st.readDir()
	if errors.Is(err, os.ErrNotExist) {
		return false // not created yet: its creation wakes it
	}
	if err != nil {
		f.reportOnce("Cannot list " + st.dir + ": " + err.Error())
		return false
	}
	if len(entries) > maxFolderFiles {
		f.refuseOverBound() // the listing is cut: the new session's file may not be in it
		return false
	}
	root, err := st.openRoot()
	if err != nil {
		f.reportOnce("Cannot open " + st.dir + ": " + err.Error())
		return false
	}
	defer root.Close()
	dirs := []string{f.s.Dir, droidCWD(f.s.Dir)}
	var found []string
	ids := map[string]string{}
	for _, file := range sessionFiles(st, entries) {
		if _, ignored := f.ignored[file.name]; f.s.before[file.name] || ignored {
			continue
		}
		h, err := readHeader(root, file.name)
		why := ""
		switch {
		case errors.Is(err, errNoHeader):
			continue
		case errors.Is(err, errBadHeader):
			why = errBadHeader.Error()
		case err != nil:
			// Transient (open-file limits, permissions, the file vanished or
			// changed while opening): read it again on its next write.
			if len(f.unread) < maxIgnored {
				f.unread[file.name] = "cannot read it: " + err.Error()
			}
			f.reportOnce("Cannot read new Droid session file " + printable(filepath.Join(st.dir, file.name)) + " (read again on its next write): " + err.Error())
			continue
		case h.worker():
			why = "it is a Worker's session"
		case !slices.Contains(dirs, filepath.Clean(h.CWD)):
			why = "it ran in " + printable(h.CWD) + ", not " + f.s.Dir
		}
		delete(f.unread, file.name)
		if why != "" {
			if len(f.ignored) < maxIgnored {
				f.ignored[file.name] = why
			}
			f.reportOnce("Skipping new Droid session file " + printable(filepath.Join(st.dir, file.name)) + ": " + why + ".")
			continue
		}
		found = append(found, file.name)
		ids[file.name] = h.ID
	}
	switch len(found) {
	case 0:
		return false
	case 1:
		f.s.name, f.s.File, f.s.ID = found[0], filepath.Join(st.dir, found[0]), ids[found[0]]
		return true
	}
	f.ambiguous = true
	slices.Sort(found)
	f.refuse(": " + printable(strings.Join(found, " and ")) + " appeared together in " + st.dir +
		"; another droid runs in this folder, so neither is streamed. To stream one, quit it and run 'entire stream droid -- --resume <id>'.")
	return false
}

// start starts the stream once the file exists and has its header, if the
// header names the expected session (when known) and a cwd inside the
// checkout. A failure is reported once and retried on the file's next
// write.
func (f *follower) start() {
	if f.s.name == "" && !f.discover() {
		return
	}
	st, name, file := f.s.store, f.s.name, f.s.File
	ok, h, err := st.present(name)
	switch {
	case errors.Is(err, ErrNotRegular):
		f.refuse(" file " + file + ": it is a symbolic link or not a regular file.")
		return
	case !ok && err == nil, errors.Is(err, errNoHeader):
		return // not (fully) written yet, or being renamed over
	case errors.Is(err, errBadHeader):
		f.refuse(" file " + file + ": " + errBadHeader.Error() + ".")
		return
	case err != nil:
		f.refuse(" file " + file + ": " + err.Error())
		return
	case f.s.ID != "" && h.ID != f.s.ID:
		f.refuse(" file " + file + ": its header names session " + h.ID + ", not " + f.s.ID + ".")
		return
	case h.worker():
		f.refuse(" file " + file + ": it is a Worker's session, which streams with its parent (not yet supported).")
		return
	case !newCheckout(f.cfg.Repo).contains(h.CWD):
		f.refuse(" " + h.ID + " (" + file + "): it ran in " + printable(h.CWD) + ", outside " + f.cfg.Repo + ".")
		return
	}
	tr := sessionsource.Transcript{
		SessionID:  h.ID,
		Agent:      AgentName,
		CWD:        f.cfg.Repo,
		NewAdapter: func() sessionsource.Adapter { return transcript.NewDroidAdapter() },
		Open:       func() (*os.File, error) { return st.openRead(name) },
		// Droid rewrites line 1 in place, and may rename a copy over it.
		RewritesInPlace: true,
	}
	started, err := f.starter.Start(f.ctx, tr)
	if err != nil {
		f.refuse(" " + h.ID + ": cannot start its stream: " + err.Error())
		return
	}
	f.sess, f.id = started, h.ID
	f.cfg.Report("Streaming Droid session " + h.ID)
}

// seen lists up to three new files discover set aside or couldn't read.
func (f *follower) seen() string {
	var names []string
	for name := range f.ignored {
		names = append(names, name)
	}
	for name := range f.unread {
		names = append(names, name)
	}
	slices.Sort(names)
	var list []string
	for _, name := range names[:min(len(names), 3)] {
		why, ok := f.ignored[name]
		if !ok {
			why = f.unread[name]
		}
		list = append(list, printable(name)+" ("+why+")")
	}
	more := ""
	if len(names) > 3 {
		more = fmt.Sprintf(", and %d more", len(names)-3)
	}
	return "Seen: " + strings.Join(list, ", ") + more + "."
}

// finish ends and flushes the session, or says why there is none.
func (f *follower) finish() {
	what := "Droid session file " + f.s.File
	if f.s.name == "" {
		what = "The new Droid session's file"
	}
	switch {
	case f.sess == nil && f.refused:
		f.cfg.Report(what + " was refused (see above); nothing was streamed.")
		return
	case f.sess == nil && f.s.name == "" && len(f.ignored)+len(f.unread) > 0:
		f.cfg.Report("None of the new files of " + f.s.store.dir + " was the new Droid session's; nothing was streamed. " + f.seen())
		return
	case f.sess == nil:
		f.cfg.Report(what + " was not written; nothing was streamed.")
		return
	}
	name := "Droid session " + f.id
	sessionsource.End(f.ctx, f.cfg.FinalFlush, f.cfg.Report, name, []sessionsource.Named{{Name: name, Session: f.sess}})
	f.cfg.Report(name + " ended")
}

func (f *follower) stop() {
	if f.sess != nil {
		f.sess.Stop()
		f.sess = nil
	}
}

// printable quotes s when it holds an unprintable character: names and
// cwds come from Droid's files and reports go to the terminal as is.
func printable(s string) string {
	if strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
		return strconv.Quote(s)
	}
	return s
}
