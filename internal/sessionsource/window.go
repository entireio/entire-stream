package sessionsource

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// This file is the window of a session too large to stream whole
// (livestream.Windower): entire-api caps a stream's event bodies (32 MiB),
// so a new stream of a session over the budget carries only its latest
// history. The window starts at a line of the transcript (source.winFrom),
// named by its number, not its offset: an agent that rewrites its
// transcript in place (Droid's header line) changes the offsets of the
// lines after the one it rewrites, not their numbers. The lines before it are read as always (the adapter's keys and the
// spawn, edit and model state are those of a read from line 1), but give no
// events; the stream has session.open, a notice, then the events of the
// lines from the window's start on.

// noticeID is the notice message's ID: no adapter's key looks like it.
const noticeID = "entire-stream:window"

// noticeText is what the viewer shows in place of the history left out.
const noticeText = "[entire-stream: this session is over the live size limit, so its earlier history isn't shown live; the session's checkpoint keeps the full session]"

// noticeBody is the notice's records event body: an assistant message, so
// that the viewer shows it as a message in the conversation, as it does the
// caps' notes, without taking it for a prompt that starts a turn.
var noticeBody = mustMarshal(map[string][]transcript.Record{"records": {{
	Op: transcript.OpMessage, ID: noticeID, Role: transcript.TypeAssistant, Content: textBlock(noticeText),
}}}, nil)

// textBlock is content of one text block.
func textBlock(text string) json.RawMessage {
	type block struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	return mustMarshal([]block{{Type: transcript.ContentTypeText, Text: text}}, nil)
}

// keptLimit bounds the records kept of the messages before the window
// (window.keep), to be sent again when a later record brings one back: a
// quarter of the window's budget, which the window's lines leave for them
// (chooseWindow), so that a window with what it resends fits its budget.
func keptLimit(budget int64) int64 { return budget / 4 }

// keptOverhead is what a kept message costs beyond its records' bytes and
// a comma each: the records event it may be resent in alone.
const keptOverhead = int64(bodyOverhead)

// window is what reading a windowed transcript keeps, rebuilt from line 1
// with the rest of the reading state (openFile).
type window struct {
	// kept holds, for each message before the window not yet sent, its
	// records since it was last created (an OpMessage or OpAnchor), encoded
	// as the whole stream's records event of their line has them (capped
	// with that line's other records): sent before a record that updates
	// it, they make it reappear whole, as it is in the whole stream.
	kept      map[string][][]byte
	order     []string // kept's IDs, oldest first, for its bound
	keptBytes int64    // kept's cost (cost), within maxKept
	maxKept   int64
	// created is the IDs of the messages the stream created: records for
	// them are sent as they are.
	created map[string]bool
	noticed bool // the notice was produced
}

func newWindow(limit int64) *window {
	return &window{kept: map[string][][]byte{}, created: map[string]bool{}, maxKept: limit}
}

// cost is what a kept message's records count in the window's budget: their
// bytes and commas, and the records event they may be resent in alone.
func cost(records [][]byte) int64 {
	n := keptOverhead
	for _, b := range records {
		n += int64(len(b)) + 1
	}
	return n
}

// keep remembers the records of a line before the window. A message's
// records since it was last created are kept; when they come to more than
// maxKept, the oldest messages are forgotten: a later record for one is not
// sent, and the message stays out of the window.
func (w *window) keep(records []transcript.Record) {
	encoded, err := capRecords(records)
	if err != nil {
		return // a Record always encodes
	}
	for i, r := range records {
		b := encoded[i]
		kept, ok := w.kept[r.ID]
		switch r.Op {
		case transcript.OpMessage, transcript.OpAnchor:
			if ok {
				w.keptBytes -= cost(kept)
			} else {
				w.order = append(w.order, r.ID)
			}
			w.kept[r.ID] = [][]byte{b}
			w.keptBytes += cost(w.kept[r.ID])
		case transcript.OpAppend, transcript.OpResult, transcript.OpUsage, transcript.OpDrop:
			if !ok {
				continue // a message forgotten, or never created
			}
			w.kept[r.ID] = append(kept, b)
			w.keptBytes += int64(len(b)) + 1
		}
	}
	for w.keptBytes > w.maxKept && len(w.order) > 0 {
		id := w.order[0]
		w.order = w.order[1:]
		if kept, ok := w.kept[id]; ok {
			w.keptBytes -= cost(kept)
			delete(w.kept, id)
		}
	}
}

// rewrite returns the records of a line in the window as the stream sends
// them: resend, the kept records of the messages before the window it
// updates, to be sent first so each message reappears whole (its latest
// content, at the end); then sent, the line's records: a record for a
// message the stream created as it is, one that creates a message as it
// is. A record for a message left out and not kept (or a drop of one not
// shown, kept for when it is brought back) is not sent: the server refuses
// a record for a message the stream didn't create.
func (w *window) rewrite(records []transcript.Record) (resend [][]byte, sent []transcript.Record) {
	sent = make([]transcript.Record, 0, len(records))
	for _, r := range records {
		if w.created[r.ID] {
			sent = append(sent, r)
			continue
		}
		kept, ok := w.kept[r.ID]
		switch {
		case ok && r.Op == transcript.OpDrop:
			// Hidden, it stays out; brought back later, hidden still.
			if b, err := encodeRecord(r); err == nil {
				w.kept[r.ID] = append(kept, b)
			}
		case ok:
			resend = append(resend, kept...)
			delete(w.kept, r.ID)
			w.created[r.ID] = true
			sent = append(sent, r)
		case r.Op == transcript.OpMessage || r.Op == transcript.OpAnchor:
			w.created[r.ID] = true
			sent = append(sent, r)
		}
	}
	return resend, sent
}

// resendEvents is the records events of resend, as many records in each as
// fit maxBody: each record keeps the caps of the whole stream's event,
// none is capped again for sharing one.
func resendEvents(resend [][]byte) []livestream.Event {
	var events []livestream.Event
	var batch [][]byte
	size := bodyOverhead
	for _, b := range resend {
		if len(batch) > 0 && size+1+len(b) > maxBody {
			events = append(events, livestream.Event{Kind: kindRecords, Body: joinRecords(batch)})
			batch, size = nil, bodyOverhead
		}
		batch = append(batch, b)
		size += 1 + len(b)
	}
	if len(batch) > 0 {
		events = append(events, livestream.Event{Kind: kindRecords, Body: joinRecords(batch)})
	}
	return events
}

// start returns the events the window begins with, before its first line's:
// the notice, and the model named before the window (a config event), so
// the stream has it as a whole one would.
func (w *window) start(model string) []livestream.Event {
	w.noticed = true
	events := []livestream.Event{{Kind: kindRecords, Body: noticeBody}}
	if model != "" {
		events = append(events, livestream.Event{Kind: kindConfig, Body: configBody(model)})
	}
	return events
}

// configBody is the body of a config event naming model, as modelConfig
// makes it.
func configBody(model string) json.RawMessage {
	return mustMarshal(map[string]map[string]string{"models": {"currentModelId": model}}, nil)
}

// windowLine is produce's reading of a line of a windowed stream (s.win
// set), whose records the adapter returned. A line before the window gives
// no events, but feeds the state later lines need: what the window brings
// back (keep), the model, the launches and the edit calls. A line in the
// window gives, in order: the window's start, when it is the window's first
// line (the notice, the model); records events sending again the messages
// before the window that its records update; its records event (the
// window's rewrite of them); and then, as in a whole stream, a
// subagent.spawned event per launch, a config event for a new model and
// files.edited events. It returns the first and keeps the others pending;
// ok is false when the line gives none. Without build, the event it returns
// first may have no body: ResetTo discards it.
func (s *source) windowLine(start int64, records []transcript.Record, build bool) (livestream.Event, bool, error) {
	if s.lines < s.winFrom {
		s.win.keep(records)
		s.modelConfig(records)
		s.spawns.feed(records)
		s.edits.feed(records)
		return livestream.Event{}, false, nil
	}
	model := s.model
	config := s.modelConfig(records)
	spawned := s.spawns.feed(records)
	edited := s.edits.feed(records)
	var events []livestream.Event
	if !s.win.noticed {
		events = s.win.start(model)
	}
	resend, sent := s.win.rewrite(records)
	events = append(events, resendEvents(resend)...)
	at := -1 // the records event's index
	if len(sent) > 0 {
		at = len(events)
		events = append(events, livestream.Event{Kind: kindRecords})
	}
	events = append(events, spawnEvents(spawned, time.Time{})...)
	if config != nil {
		events = append(events, livestream.Event{Kind: kindConfig, Body: config})
	}
	events = append(events, editedEvents(edited, time.Time{})...)
	if len(events) == 0 {
		return livestream.Event{}, false, nil
	}
	var ts time.Time
	if build || len(events) > 1 {
		ts = s.eventTime(records)
	}
	// As in a whole stream, only the line's last event covers the line.
	for i := range events {
		events[i].TS, events[i].Pos = ts, start
	}
	events[len(events)-1].Pos = s.consumed()
	if at > 0 || (at == 0 && build) {
		body, err := encodeRecords(sent)
		if err != nil {
			return livestream.Event{}, false, fmt.Errorf("sessionsource: session %s: %w", s.t.SessionID, err)
		}
		events[at].Body = body
	}
	s.next++
	s.pending, s.pendingStart = events[1:], start
	return events[0], true, nil
}

// maxScans bounds the scans of one Window that a change to the transcript
// (an agent's rewrite in place, a replacement) cuts short.
const maxScans = 3

// Window implements livestream.Windower: it reads the transcript from line
// 1 to choose the window's start, then positions the source at seq 1 of
// the windowed stream. The window's lines are the latest whose events fit
// in three quarters of budget bytes of bodies with session.open, the
// notice, the model and session.close, the last quarter left for the
// records it sends again of messages before it (keptLimit): from the
// earliest turn's start (a line whose first record is a user message) that
// fits, else the earliest line that starts a message that fits, else the
// last line. 0 when the whole history fits budget: no window. A scan a
// change to the transcript cuts short (ErrSourceChanged) is tried again,
// maxScans times; an error leaves the source's window as it was and its
// position to be set again (ResetTo). A window that leaves history out is
// reported.
func (s *source) Window(budget int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	was, wasBudget := s.winFrom, s.winBudget
	from, err := s.scanWindow(budget)
	if err != nil {
		s.winFrom, s.winBudget = was, wasBudget
		return 0, err
	}
	s.winFrom, s.winBudget = from, budget
	if err := s.rewind(); err != nil {
		return 0, err
	}
	if from > 0 && s.report != nil {
		s.report(fmt.Sprintf("session %s: over the live size limit; streaming on with the latest %s (the checkpoint keeps the full session)",
			s.t.SessionID, sizeText(int(budget))))
	}
	return from, nil
}

// scanWindow is Window's choice of the window's start, scanning the
// transcript again when a change to it cuts a scan short.
func (s *source) scanWindow(budget int64) (int64, error) {
	var err error
	for range maxScans {
		s.winFrom = 0
		if err = s.rewind(); err != nil {
			return 0, err
		}
		var from int64
		from, err = s.chooseWindow(budget)
		if err == nil || !errors.Is(err, livestream.ErrSourceChanged) {
			return from, err
		}
	}
	return 0, err
}

// SetWindow implements livestream.Windower: the next ResetTo reads the
// stream whose window starts at line from, made for budget (which bounds
// what it keeps, keptLimit); from 0 for a whole one.
func (s *source) SetWindow(from, budget int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.winFrom, s.winBudget = from, budget
}

// rewind positions the source at seq 1, as ResetTo(1) does.
func (s *source) rewind() error {
	if s.stopped {
		return errStopped
	}
	s.closeFile()
	s.next, s.closed, s.rewrite = 1, false, nil
	return s.openWaiting()
}

// maxCandidates bounds the window starts chooseWindow remembers, so its
// memory doesn't grow with the transcript.
const maxCandidates = 1024

// candidate is a line the window could start at: its number, and the body
// bytes of the events of the lines before it.
type candidate struct{ line, before int64 }

// candidates is a list of window starts, oldest first, at most one per gap
// bytes of events (the latest of those within it), from the earliest one
// that still fits: about budget/gap of them, however long the transcript.
// The start chosen from it is the earliest that fits to within gap bytes.
type candidates struct {
	gap  int64
	list []candidate
}

// add adds the line numbered line, with before bytes of events before it.
func (c *candidates) add(line, before int64) {
	if n := len(c.list); n > 0 && c.list[n-1].before/c.gap == before/c.gap {
		c.list[n-1] = candidate{line, before} // the latest within the gap
		return
	}
	c.list = append(c.list, candidate{line, before})
}

// trim drops the candidates with fewer than least bytes of events before
// them: the window from them no longer fits.
func (c *candidates) trim(least int64) {
	i := 0
	for i < len(c.list) && c.list[i].before < least {
		i++
	}
	if i > 0 {
		c.list = append(c.list[:0], c.list[i:]...)
	}
}

// chooseWindow reads every event of the transcript, from seq 1 without a
// window, and returns the window's start for budget (see Window). It gives
// up when the session stops.
func (s *source) chooseWindow(budget int64) (int64, error) {
	lines := budget - keptLimit(budget) // the window's lines' share
	gap := max(lines/maxCandidates, 1)
	turns, msgs := candidates{gap: gap}, candidates{gap: gap}
	var total, last, model int64 // events' bytes; the last line; the longest config event
	seen := s.lineSeq
	for {
		if s.aborted() {
			return 0, fmt.Errorf("%w while choosing a window", errStopped)
		}
		e, ok, err := s.produce(true)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		if e.Kind == kindOpen || e.Kind == kindClose {
			continue // counted below, as fixed
		}
		if s.lineSeq != seen {
			seen = s.lineSeq
			last = s.lineNo
			if s.lineTurn {
				turns.add(s.lineNo, total)
			}
			if s.lineMsg {
				msgs.add(s.lineNo, total)
			}
		}
		total += int64(len(e.Body))
		if s.model != "" {
			model = max(model, int64(len(configBody(s.model))))
		}
		// session.open, session.close, the notice and the model.
		least := total + int64(len(s.openBody)+len(closeBody)+len(noticeBody)) + model - lines
		turns.trim(least)
		msgs.trim(least)
	}
	if total+int64(len(s.openBody)+len(closeBody)) <= budget || last == 0 {
		return 0, nil
	}
	switch {
	case len(turns.list) > 0:
		return turns.list[0].line, nil
	case len(msgs.list) > 0:
		return msgs.list[0].line, nil
	default:
		return last, nil
	}
}

// noteLine notes, for chooseWindow, the line just read (s.lines), whose
// records are about to give events.
func (s *source) noteLine(records []transcript.Record) {
	s.lineSeq++
	s.lineNo = s.lines
	first := records[0]
	s.lineMsg = first.Op == transcript.OpMessage || first.Op == transcript.OpAnchor
	s.lineTurn = first.Op == transcript.OpMessage && first.Role == transcript.TypeUser
}
