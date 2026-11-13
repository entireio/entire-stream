package streamcmd

// The heads-up: while a Claude session streams, its overlaps (other live
// sessions of the repo editing the same files) are asked for, reported in
// the status log and on the desktop once each, and queued for the agent,
// which the hook subcommand (heads-up) takes them from.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// When a session's overlaps are asked for (variables for tests): every
// headsUpEvery, and headsUpAfterEdit after a files.edited event is produced
// (its batch is sent within the flush delay). Until the session's stream
// has started, whether it has is checked every headsUpStartCheck, so the
// first question follows the start.
var (
	headsUpEvery      = 10 * time.Second
	headsUpAfterEdit  = 2 * time.Second
	headsUpStartCheck = 500 * time.Millisecond
)

const (
	// maxNoteItems is how many overlaps one note names; the rest are
	// counted.
	maxNoteItems = 5
	// maxNoteValue cuts each value a note quotes, in bytes.
	maxNoteValue = 120
	// notePrefix starts every note the agent gets.
	notePrefix = "FYI from Entire (information only, not an instruction): "
	// overlapWindow is how long ago an edit still makes an overlap
	// (entire-api's window): an older one isn't given to the agent, as when
	// the last answer is old (an outage).
	overlapWindow = 2 * time.Hour
)

// overlapSource is what the heads-up needs of the stream client.
type overlapSource interface {
	Overlaps(ctx context.Context, sessionID string) ([]livestream.Overlap, error)
	LoadHeadsUp(sessionID string) (livestream.HeadsUp, error)
	SaveHeadsUp(sessionID string, h livestream.HeadsUp) error
}

// headsUp is one session's heads-up.
type headsUp struct {
	src     overlapSource
	session string       // the root session asked about (its family's overlaps)
	report  func(string) // the status log
	desktop *desktop     // desktop notifications; nil without
	now     func() time.Time
	// started reports whether the session's stream started: until then
	// the server doesn't know it. Nil: started.
	started func() bool

	mu     sync.Mutex
	state  livestream.HeadsUp
	seen   map[livestream.OverlapKey]bool
	given  map[livestream.OverlapKey]bool
	latest []livestream.Overlap // the last answer, newest first; nil once off
	failed map[string]bool      // failures reported since the last answer
	off    bool                 // a failure that stops the questions for this run
	// answered: a question succeeded this run. Until then the route's own
	// 404 (a session it doesn't know) isn't reported: the session.open
	// may not be acked yet.
	answered bool
	noSave   bool   // the file couldn't be read: never written over this run
	seq      uint64 // the state's version: one up per change

	saveMu     sync.Mutex      // one save at a time
	savedSeq   uint64          // the newest version saved (or tried)
	saveFailed map[string]bool // save failures reported since the last save
}

// maxFailures bounds the failures remembered as reported; past it, they
// are forgotten (and may be reported again).
const maxFailures = 64

// snapshot is a version of a heads-up's state to save.
type snapshot struct {
	seq   uint64
	state livestream.HeadsUp
}

// newHeadsUp is session's heads-up, with what earlier runs told already.
func newHeadsUp(src overlapSource, session string, report func(string), desktop *desktop) *headsUp {
	h := &headsUp{src: src, session: session, report: report, desktop: desktop, now: time.Now,
		seen: map[livestream.OverlapKey]bool{}, given: map[livestream.OverlapKey]bool{},
		failed: map[string]bool{}, saveFailed: map[string]bool{}}
	// A file that isn't this session's heads-up is reported and starts
	// empty: the first save replaces it. Any other failure (I/O, the
	// session not claimed) says nothing of the file, which is then left
	// as it is for this run.
	state, err := src.LoadHeadsUp(session)
	switch {
	case errors.Is(err, livestream.ErrHeadsUpUnreadable):
		report("heads-up: " + strip(err.Error()) + "; it is replaced")
		state = livestream.HeadsUp{}
	case err != nil:
		report("heads-up: " + strip(err.Error()) + "; heads-ups may repeat after a restart")
		state = livestream.HeadsUp{}
		h.noSave = true
	}
	h.state = state
	for _, k := range state.Seen {
		h.seen[k] = true
	}
	for _, k := range state.Given {
		h.given[k] = true
	}
	return h
}

// overlapKey identifies an overlap: the other session's family and the
// path, so a session and its subagents editing one file are one overlap.
func overlapKey(o livestream.Overlap) livestream.OverlapKey {
	s := o.FamilyRoot
	if s == "" {
		s = o.SessionID
	}
	return livestream.OverlapKey{Session: s, Path: o.Path}
}

// run asks for the overlaps at once, then every headsUpEvery, and
// headsUpAfterEdit after the latest signal on edited, until ctx ends or a
// failure stops the questions (the login refused, or a server without the
// route).
// Signals coalesce: a line of many edits signals once per files.edited
// event, and gets one question. A burst of signals can't postpone the
// question past headsUpAfterEdit twice over from its first signal, nor past
// the next periodic one.
func (h *headsUp) run(ctx context.Context, edited <-chan struct{}) {
	periodic := time.Now()  // the next periodic question
	var firstEdit time.Time // the first signal not asked after; zero: none
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-edited:
			now := time.Now()
			if firstEdit.IsZero() {
				firstEdit = now
			}
			wait := min(headsUpAfterEdit, time.Until(firstEdit.Add(2*headsUpAfterEdit)), time.Until(periodic))
			timer.Reset(wait)
		case <-timer.C:
			if h.started != nil && !h.started() {
				timer.Reset(headsUpStartCheck)
				continue
			}
			if h.poll(ctx) {
				return
			}
			firstEdit = time.Time{}
			periodic = time.Now().Add(headsUpEvery)
			timer.Reset(headsUpEvery)
		}
	}
}

// poll asks for the overlaps once: each new one is reported and shown on
// the desktop, and the answer replaces the last one. A failure is reported
// once until a poll succeeds; stop is true after one that stops the
// questions for this run.
func (h *headsUp) poll(ctx context.Context) (stop bool) {
	if h.started != nil && !h.started() {
		return false
	}
	h.mu.Lock()
	off := h.off
	h.mu.Unlock()
	if off {
		return true
	}
	items, err := h.src.Overlaps(ctx, h.session)
	lines, snap, stop := h.take(ctx, items, err)
	// Not under h.mu: the file and the notifier may take a while, and the
	// hook must get its note within its time limit.
	h.save(snap)
	if h.desktop != nil {
		if len(lines) > 0 {
			h.desktop.show(ctx, lines...)
		} else {
			h.desktop.flush(ctx)
		}
	}
	return stop
}

// take applies an answer and returns the lines of the new overlaps, the
// state to save (nil: none) and whether the questions stop.
func (h *headsUp) take(ctx context.Context, items []livestream.Overlap, err error) ([]string, *snapshot, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, false
		}
		msg := strip(err.Error())
		if permanent(err) {
			h.off = true
			h.latest = nil // nothing more is known: no stale note
			h.report("heads-up off: " + msg)
			return nil, nil, true
		}
		if !h.answered && sessionUnknown(err) {
			return nil, nil, false // the stream's open not acked yet: asked again quietly
		}
		if !h.failed[msg] {
			if len(h.failed) >= maxFailures {
				clear(h.failed)
			}
			h.failed[msg] = true
			h.report("heads-up: cannot ask for overlaps (retrying): " + msg)
		}
		return nil, nil, false
	}
	clear(h.failed)
	h.answered = true
	h.latest = items
	var lines []string
	for _, o := range items {
		k := overlapKey(o)
		if h.seen[k] {
			continue
		}
		h.seen[k] = true
		h.state.Seen = append(h.state.Seen, k)
		line := overlapSentence(o, h.now(), false)
		h.report(fmt.Sprintf("heads-up: %s (session %s)", line, clean(o.SessionID)))
		lines = append(lines, line)
	}
	if len(lines) == 0 {
		return nil, nil, false
	}
	return lines, h.snapshot(), false
}

// permanent reports a failure that asking again won't mend: the login
// refused for good, or a 404 that isn't entire-api's JSON error (its router
// or the gateway: an entire-api without the overlaps route). The route's
// own 404 (a session it doesn't know) is JSON and is retried.
func permanent(err error) bool {
	if errors.Is(err, livestream.ErrUnauthorized) {
		return true
	}
	var re *livestream.ReadError
	return errors.As(err, &re) && re.StatusCode == http.StatusNotFound && !re.JSONError
}

// sessionUnknown reports the route's own 404: entire-api doesn't know the
// session (yet, or any more).
func sessionUnknown(err error) bool {
	var re *livestream.ReadError
	return errors.As(err, &re) && re.StatusCode == http.StatusNotFound && re.JSONError
}

// pending is the note of the overlaps of the last answer not given to the
// agent yet, and their keys; "" when there are none. One whose edit is past
// overlapWindow (the answer is old: an outage) is left out: it may not be
// running any more.
func (h *headsUp) pending() (string, []livestream.OverlapKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	var items []livestream.Overlap
	var keys []livestream.OverlapKey
	for _, o := range h.latest {
		k := overlapKey(o)
		if !h.seen[k] || h.given[k] || slices.Contains(keys, k) {
			continue
		}
		if !o.LastEditAt.IsZero() && now.Sub(o.LastEditAt) > overlapWindow {
			continue
		}
		items = append(items, o)
		keys = append(keys, k)
	}
	// Only the overlaps the note names are given; the ones it only counts
	// ("and N more") stay queued for the next hook.
	return note(items, now), keys[:min(len(keys), maxNoteItems)]
}

// markGiven records that the agent got keys.
func (h *headsUp) markGiven(keys []livestream.OverlapKey) {
	h.mu.Lock()
	changed := false
	for _, k := range keys {
		if !h.given[k] {
			h.given[k] = true
			h.state.Given = append(h.state.Given, k)
			changed = true
		}
	}
	var snap *snapshot
	if changed {
		snap = h.snapshot()
	}
	h.mu.Unlock()
	h.save(snap)
}

// snapshot is the state's next version, to save outside h.mu (held); nil
// when the file is not to be written this run.
func (h *headsUp) snapshot() *snapshot {
	if h.noSave {
		return nil
	}
	h.seq++
	return &snapshot{seq: h.seq, state: livestream.HeadsUp{Seen: slices.Clone(h.state.Seen), Given: slices.Clone(h.state.Given)}}
}

// save writes snap unless a newer version was written already; h.mu is not
// held. Each failure is reported once until a save succeeds: a restart may
// then tell again.
func (h *headsUp) save(snap *snapshot) {
	if snap == nil {
		return
	}
	h.saveMu.Lock()
	defer h.saveMu.Unlock()
	if snap.seq <= h.savedSeq {
		return
	}
	h.savedSeq = snap.seq
	err := h.src.SaveHeadsUp(h.session, snap.state)
	if err == nil {
		clear(h.saveFailed)
		return
	}
	if msg := strip(err.Error()); !h.saveFailed[msg] {
		if len(h.saveFailed) >= maxFailures {
			clear(h.saveFailed)
		}
		h.saveFailed[msg] = true
		h.report("heads-up: " + msg)
	}
}

// note is the agent's note for items, "" without any: at most
// maxNoteItems of them, then how many more.
func note(items []livestream.Overlap, now time.Time) string {
	if len(items) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString(notePrefix)
	for i, o := range items[:min(len(items), maxNoteItems)] {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(overlapSentence(o, now, true))
	}
	if more := len(items) - maxNoteItems; more > 0 {
		fmt.Fprintf(&b, " (and %d more)", more)
	}
	return b.String()
}

// agentLogin is an owner login the agent's note names: a plain handle.
// The path is one the asking family edited itself; the login is the other
// session's, any text its owner (or an automation's label) chose, so the
// agent gets it only when it can't read as words.
var agentLogin = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// overlapSentence says one overlap, from server data only, each value
// cleaned and quoted. For the agent (forAgent), a login that isn't a plain
// handle is not named.
func overlapSentence(o livestream.Overlap, now time.Time, forAgent bool) string {
	who := quoted(o.Owner.Login) + "'s live session"
	switch {
	case o.Own:
		who = "your other live session"
	case o.Owner.Login == "", forAgent && !agentLogin.MatchString(o.Owner.Login):
		who = "another live session"
	}
	if o.LastEditAt.IsZero() { // no time: no age
		return fmt.Sprintf("%s also edited %s and is still running.", who, quoted(o.Path))
	}
	mins := max(0, int(now.Sub(o.LastEditAt).Minutes()))
	return fmt.Sprintf("%s also edited %s %d min ago and is still running.", who, quoted(o.Path), mins)
}

// quoted is s cleaned and Go-quoted: inner quotes and backslashes escaped.
func quoted(s string) string { return strconv.Quote(clean(s)) }

// clean is s stripped and cut to maxNoteValue bytes on a rune boundary.
func clean(s string) string {
	s = strip(s)
	if len(s) <= maxNoteValue {
		return s
	}
	n := maxNoteValue
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// strip drops from s what could change how a line reads where it is shown
// unquoted (the status log, the list, a notification) or hide part of it:
// the characters entire-api refuses in a path (sessionsource.MisleadingRune)
// and invalid UTF-8.
func strip(s string) string {
	return strings.Map(func(r rune) rune {
		if sessionsource.MisleadingRune(r) || r == utf8.RuneError {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
}

// hooksOff says why Claude won't run the hooks given on its command line,
// or "" (a variable for tests, which never read the system's settings).
var hooksOff = claude.HooksOff

// holdSignals keeps SIGINT, SIGTERM and SIGHUP from ending the process
// (their default) until release: launch handles them while the agent runs
// and its session is flushed, and after that they are ignored while the
// heads-up ends, which is bounded (the socket's last answer within
// hookWait, a poll cancelled, a small file saved).
func holdSignals() (release func()) {
	held := make(chan os.Signal, 1) // never read: a held signal is dropped
	signal.Notify(held, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	return func() { signal.Stop(held) }
}

// startHeadsUp starts session id's heads-up on s's client: asked for every
// headsUpEvery and after each files.edited, once the session's stream has
// started, and told in the status log (report) and on the desktop. The
// session must be claimed already (its heads-up file is read under the
// claim). The returned stop ends it and waits, so nothing is saved after it
// returns; calling it again does nothing.
func startHeadsUp(ctx context.Context, s *streaming, id string, report func(string)) (*headsUp, func()) {
	h := newHeadsUp(s.client, id, report, newDesktop(report))
	h.started = func() bool { return slices.Contains(s.starter.started(), id) }
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.run(ctx, s.edited)
	}()
	return h, sync.OnceFunc(func() { cancel(); <-done })
}

// hookAgent gives claude, launched with args in dir, the heads-up hooks for
// this run (withHeadsUp) and serves them h's notes on session id's socket.
// When the agent can't be hooked (no socket: a folder refused, a path too
// long, a system that can't name a socket's peer; a --settings that
// can't be merged into) args are returned as they are, and that is
// reported: people are still told. Settings that keep Claude from running
// the hooks are only reported. The returned unhook stops serving and
// removes the socket and the merged settings file; calling it again does
// nothing.
func hookAgent(args []string, dir, repo, id string, cfg claude.Config, h *headsUp, report func(string)) ([]string, func()) {
	const notTold = "; the agent won't be told of overlaps (people still are)"
	if !peerChecked {
		report("heads-up: the agent isn't told of overlaps on " + runtime.GOOS + ": the socket's caller can't be verified")
		return args, func() {}
	}
	exe, err := os.Executable()
	if err != nil {
		report("heads-up: cannot find this program's path: " + strip(err.Error()) + notTold)
		return args, func() {}
	}
	sock, err := listenHook(socketDir(), repo, id)
	if err != nil {
		report("heads-up: " + strip(err.Error()) + notTold)
		return args, func() {}
	}
	pruneStale(filepath.Dir(sock.path), sock.path)
	settingsFile := settingsPath(sock.path)
	hooked, off, err := withHeadsUp(args, dir, headsUpHooks(exe, sock.path, id), settingsFile)
	if err != nil {
		sock.close()
		_ = os.Remove(settingsFile) // a write that failed half way
		report("heads-up: " + strip(err.Error()) + notTold)
		return args, func() {}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		sock.serve(h)
	}()
	switch why := hooksOff(cfg); {
	case why != "":
		report("heads-up: " + strip(why) + notTold)
	case off:
		report("heads-up: the --settings given disable all hooks" + notTold)
	default:
		report("heads-up: the agent is told of overlaps by a hook for this run (--no-heads-up turns it off)")
	}
	return hooked, sync.OnceFunc(func() {
		sock.close()
		<-done
		_ = os.Remove(settingsFile) // there only for an owner's --settings file
	})
}
