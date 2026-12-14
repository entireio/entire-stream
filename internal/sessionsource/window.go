package sessionsource

import (
	"encoding/json"
	"fmt"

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

// maxKept bounds the records kept of the messages before the window
// (window.keep), in encoded bytes. It is a constant, not a share of the
// budget: the events of a resumed stream depend on it, and a resume knows
// only the window's start.
const maxKept = 8 << 20

// window is what reading a windowed transcript keeps, rebuilt from line 1
// with the rest of the reading state (openFile).
type window struct {
	// kept holds, for each message before the window not yet sent, its
	// records since it was last created (an OpMessage or OpAnchor), encoded:
	// sent before a record that updates it, they make it reappear whole.
	kept      map[string][][]byte
	order     []string // kept's IDs, oldest first, for its bound
	keptBytes int64
	maxKept   int64
	// created is the IDs of the messages the stream created: records for
	// them are sent as they are.
	created map[string]bool
	noticed bool // the notice was produced
}

func newWindow(limit int64) *window {
	return &window{kept: map[string][][]byte{}, created: map[string]bool{}, maxKept: limit}
}

// keep remembers the records of a line before the window. A message's
// records since it was last created are kept; when they come to more than
// maxKept bytes, the oldest messages are forgotten: a later record for one
// is not sent, and the message stays out of the window.
func (w *window) keep(records []transcript.Record) {
	for _, r := range records {
		b, err := json.Marshal(r)
		if err != nil {
			continue // a Record always encodes
		}
		kept, ok := w.kept[r.ID]
		switch r.Op {
		case transcript.OpMessage, transcript.OpAnchor:
			if !ok {
				w.order = append(w.order, r.ID)
			}
			w.keptBytes -= size(kept)
			w.kept[r.ID] = [][]byte{b}
		case transcript.OpAppend, transcript.OpResult, transcript.OpUsage, transcript.OpDrop:
			if !ok {
				continue // a message forgotten, or never created
			}
			w.kept[r.ID] = append(kept, b)
		}
		w.keptBytes += int64(len(b))
	}
	for w.keptBytes > w.maxKept && len(w.order) > 0 {
		id := w.order[0]
		w.order = w.order[1:]
		w.keptBytes -= size(w.kept[id])
		delete(w.kept, id)
	}
}

func size(records [][]byte) int64 {
	var n int64
	for _, b := range records {
		n += int64(len(b))
	}
	return n
}

// rewrite returns the records of a line in the window as the stream sends
// them: a record for a message the stream created as it is; one that
// updates a message before the window after that message's kept records,
// so the message reappears whole (its latest content, at the end); one that
// creates it as it is. A record for a message left out and not kept (or a
// drop of one not shown) is not sent: the server refuses a record for a
// message the stream didn't create.
func (w *window) rewrite(records []transcript.Record) []transcript.Record {
	out := make([]transcript.Record, 0, len(records))
	for _, r := range records {
		if w.created[r.ID] {
			out = append(out, r)
			continue
		}
		kept, ok := w.kept[r.ID]
		switch {
		case ok && r.Op == transcript.OpDrop:
			// Hidden, it stays out; brought back later, hidden still.
			if b, err := json.Marshal(r); err == nil {
				w.kept[r.ID] = append(kept, b)
			}
		case ok:
			for _, b := range kept {
				var k transcript.Record // a zero Record each: see transcript.Record
				if json.Unmarshal(b, &k) == nil {
					out = append(out, k)
				}
			}
			delete(w.kept, r.ID)
			w.created[r.ID] = true
			out = append(out, r)
		case r.Op == transcript.OpMessage || r.Op == transcript.OpAnchor:
			w.created[r.ID] = true
			out = append(out, r)
		}
	}
	return out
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

// Window implements livestream.Windower: it reads the transcript from line
// 1 to choose the window's start, then positions the source at seq 1 of
// the windowed stream. The window holds the latest lines whose events fit
// in budget bytes of bodies with session.open, the notice and
// session.close: from the earliest turn's start (a line whose first record
// is a user message) that fits, else the earliest line that starts a
// message that fits, else the last line. 0 when the whole history fits:
// no window; also when reading it fails, which the stream's read then
// meets. A window that leaves history out is reported.
func (s *source) Window(budget int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.winFrom = 0
	if err := s.rewind(); err != nil {
		return 0, err
	}
	from, err := s.chooseWindow(budget)
	if err != nil {
		// No window: the stream's own read of the history meets the same
		// error (a line redaction refuses, the transcript gone), which
		// stops it as it would without windows, or, transient, has passed.
		from = 0
	}
	s.winFrom = from
	if err := s.rewind(); err != nil {
		return 0, err
	}
	if from > 0 && s.report != nil {
		s.report(fmt.Sprintf("session %s: over the live size limit; streaming on with the latest %s (the checkpoint keeps the full session)",
			s.t.SessionID, sizeText(int(budget))))
	}
	return from, nil
}

// SetWindow implements livestream.Windower: the next ResetTo reads the
// stream whose window starts at from.
func (s *source) SetWindow(from int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.winFrom = from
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

// windowLine is what chooseWindow knows of one transcript line that produced
// events: its number, its events' body bytes, and whether its first
// record starts a turn or a message.
type windowLine struct {
	from      int64
	size      int64
	turn, msg bool
}

// chooseWindow reads every event of the transcript, from seq 1 without a
// window, and returns the window's start for budget (see Window).
func (s *source) chooseWindow(budget int64) (int64, error) {
	var lines []windowLine
	fixed := int64(len(noticeBody)) // session.open, session.close and the notice
	seen := s.lineSeq
	for {
		e, ok, err := s.produce(true)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		n := int64(len(e.Body))
		if e.Kind == kindOpen || e.Kind == kindClose {
			fixed += n
			continue
		}
		if s.lineSeq != seen {
			seen = s.lineSeq
			lines = append(lines, windowLine{from: s.lineNo, turn: s.lineTurn, msg: s.lineMsg})
		}
		lines[len(lines)-1].size += n
	}
	total := fixed - int64(len(noticeBody))
	for _, l := range lines {
		total += l.size
	}
	if total <= budget || len(lines) == 0 {
		return 0, nil
	}
	turn, msg, size := -1, -1, fixed
	for i := len(lines) - 1; i >= 0; i-- {
		if size += lines[i].size; size > budget {
			break
		}
		if lines[i].turn {
			turn = i
		}
		if lines[i].msg {
			msg = i
		}
	}
	switch {
	case turn >= 0:
		return lines[turn].from, nil
	case msg >= 0:
		return lines[msg].from, nil
	default:
		return lines[len(lines)-1].from, nil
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
