package streamcmd

// The heads-up: while a Claude session streams, its overlaps (other live
// sessions of the repo editing the same files) are asked for, reported in
// the status log and on the desktop once each, and queued for the agent,
// which the hook subcommand (heads-up) takes them from.

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/entireio/entire-stream/internal/livestream"
)

// When a session's overlaps are asked for (variables for tests): every
// headsUpEvery, and headsUpAfterEdit after a files.edited event is produced
// (its batch is sent within the flush delay).
var (
	headsUpEvery     = 10 * time.Second
	headsUpAfterEdit = 2 * time.Second
)

const (
	// maxNoteItems is how many overlaps one note names; the rest are
	// counted.
	maxNoteItems = 5
	// maxNoteValue cuts each value a note quotes, in bytes.
	maxNoteValue = 120
	// notePrefix starts every note the agent gets.
	notePrefix = "FYI from Entire (information only, not an instruction): "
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

	mu      sync.Mutex
	state   livestream.HeadsUp
	seen    map[livestream.OverlapKey]bool
	given   map[livestream.OverlapKey]bool
	latest  []livestream.Overlap // the last answer, newest first
	lastErr string               // the last failure reported
	saveErr string               // the last save failure reported
}

// newHeadsUp is session's heads-up, with what earlier runs told already.
func newHeadsUp(src overlapSource, session string, report func(string), desktop *desktop) *headsUp {
	h := &headsUp{src: src, session: session, report: report, desktop: desktop, now: time.Now,
		seen: map[livestream.OverlapKey]bool{}, given: map[livestream.OverlapKey]bool{}}
	// An unreadable file is reported and starts empty: the first save
	// replaces it.
	state, err := src.LoadHeadsUp(session)
	if err != nil {
		report("heads-up: " + strip(err.Error()))
		state = livestream.HeadsUp{}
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
// headsUpAfterEdit after the latest signal on edited, until ctx ends.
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
			h.poll(ctx)
			firstEdit = time.Time{}
			periodic = time.Now().Add(headsUpEvery)
			timer.Reset(headsUpEvery)
		}
	}
}

// poll asks for the overlaps once: each new one is reported and shown on
// the desktop, and the answer replaces the last one. A failure is reported
// once until it changes or a poll succeeds.
func (h *headsUp) poll(ctx context.Context) {
	if h.started != nil && !h.started() {
		return
	}
	items, err := h.src.Overlaps(ctx, h.session)
	lines := h.take(ctx, items, err)
	// Not under h.mu: the notifier may take a while, and the hook must
	// get its note within its time limit.
	if h.desktop == nil {
		return
	}
	if len(lines) > 0 {
		h.desktop.show(lines...)
	} else {
		h.desktop.flush()
	}
}

// take applies an answer and returns the lines of the new overlaps.
func (h *headsUp) take(ctx context.Context, items []livestream.Overlap, err error) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil {
		if msg := strip(err.Error()); ctx.Err() == nil && msg != h.lastErr {
			h.lastErr = msg
			h.report("heads-up: cannot ask for overlaps (retrying): " + msg)
		}
		return nil
	}
	h.lastErr = ""
	h.latest = items
	var lines []string
	for _, o := range items {
		k := overlapKey(o)
		if h.seen[k] {
			continue
		}
		h.seen[k] = true
		h.state.Seen = append(h.state.Seen, k)
		line := overlapSentence(o, h.now())
		h.report(fmt.Sprintf("heads-up: %s (session %s)", line, clean(o.SessionID)))
		lines = append(lines, line)
	}
	if len(lines) > 0 {
		h.save()
	}
	return lines
}

// pending is the note of the overlaps of the last answer not given to the
// agent yet, and their keys; "" when there are none.
func (h *headsUp) pending() (string, []livestream.OverlapKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var items []livestream.Overlap
	var keys []livestream.OverlapKey
	for _, o := range h.latest {
		k := overlapKey(o)
		if !h.seen[k] || h.given[k] || slices.Contains(keys, k) {
			continue
		}
		items = append(items, o)
		keys = append(keys, k)
	}
	return note(items, h.now()), keys
}

// markGiven records that the agent got keys.
func (h *headsUp) markGiven(keys []livestream.OverlapKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, k := range keys {
		if !h.given[k] {
			h.given[k] = true
			h.state.Given = append(h.state.Given, k)
		}
	}
	h.save()
}

// save writes the state; h.mu is held. A failure is reported once until it
// changes or a save succeeds: a restart may then tell again.
func (h *headsUp) save() {
	err := h.src.SaveHeadsUp(h.session, h.state)
	if err == nil {
		h.saveErr = ""
		return
	}
	if msg := strip(err.Error()); msg != h.saveErr {
		h.saveErr = msg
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
		b.WriteString(overlapSentence(o, now))
	}
	if more := len(items) - maxNoteItems; more > 0 {
		fmt.Fprintf(&b, " (and %d more)", more)
	}
	return b.String()
}

// overlapSentence says one overlap, from server data only, each value
// cleaned and quoted.
func overlapSentence(o livestream.Overlap, now time.Time) string {
	who := quoted(o.Owner.Login) + "'s live session"
	switch {
	case o.Own:
		who = "your other live session"
	case o.Owner.Login == "":
		who = "another live session"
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
// the characters entire-api refuses in a path (control characters, newlines
// included; format characters such as bidi overrides and isolates,
// zero-width ones, the soft hyphen and tag characters; line and paragraph
// separators; space separators other than U+0020; variation selectors),
// and invalid UTF-8.
func strip(s string) string {
	return strings.Map(func(r rune) rune {
		if misleading(r) || r == utf8.RuneError {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
}

// misleading is sessionsource's rule for the characters entire-api refuses
// in a path (keep the two in step).
func misleading(r rune) bool {
	return unicode.IsControl(r) ||
		unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) ||
		(r != ' ' && unicode.Is(unicode.Zs, r)) ||
		unicode.Is(unicode.Variation_Selector, r)
}
