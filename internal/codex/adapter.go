package codex

// The stream's adapter over the thread log: each line decoded with the
// CLI's codexitem.DecodeDaemon and mapped with transcript.CodexItemRecords,
// the mapping the stored transcript (transcript.Convert) uses, so a
// completed item reads the same live and stored.

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/entireio/cli/transcript"
	"github.com/entireio/cli/transcript/codexitem"
)

const (
	// maxOutput is how much of a running command's output is kept and
	// shown: its last 64 KiB. A completed command shows its own output.
	maxOutput = 64 << 10
	// maxOrphans and maxOrphanText bound the agent text kept for items not
	// started yet; more is dropped. maxDropped bounds the IDs remembered
	// for orphans dropped whole.
	maxOrphans    = 256
	maxOrphanText = 64 << 10
	maxDropped    = 256
)

// adapter turns a thread log into records, with the CLI's Codex mapping.
// Only complete lines are read; a line that doesn't decode is skipped.
// Records carry the item's own times, so replaying the log from line 1
// gives the same records. Once an item completes only its ID is kept.
type adapter struct {
	pending []byte
	items   map[string]codexitem.Item // latest state of items not yet completed
	// seeded holds open items that ignore deltas until they complete:
	// those whose state came from a history line (deltas since the
	// subscribe overlap it by an unknown amount), and those that lost
	// deltas as orphans (more would not extend what is shown).
	seeded    map[string]bool
	text      map[string]*strings.Builder // agent text from deltas, per open item
	output    map[string][]byte           // command output so far, last maxOutput bytes
	orphans   map[string]*orphan          // deltas for unknown items
	dropped   map[string]bool             // orphans dropped whole (at most maxDropped)
	droppedQ  []string                    // dropped's IDs, oldest first
	completed map[string]bool             // IDs only
}

// orphan is the agent text of an item not started yet.
type orphan struct {
	text strings.Builder
	cut  bool // some was dropped at maxOrphanText
}

func newAdapter() *adapter {
	return &adapter{
		items: map[string]codexitem.Item{}, seeded: map[string]bool{},
		text: map[string]*strings.Builder{}, output: map[string][]byte{},
		orphans: map[string]*orphan{}, dropped: map[string]bool{}, completed: map[string]bool{},
	}
}

// Feed reads chunk's complete lines (with what was left of earlier chunks)
// and returns their records.
func (a *adapter) Feed(chunk []byte) []transcript.Record {
	a.pending = append(a.pending, chunk...)
	var out []transcript.Record
	for {
		i := bytes.IndexByte(a.pending, '\n')
		if i < 0 {
			break
		}
		out = append(out, a.line(a.pending[:i])...)
		a.pending = a.pending[i+1:]
	}
	if len(a.pending) == 0 {
		a.pending = nil // let a large consumed chunk go
	}
	return out
}

// line is one log line's records.
func (a *adapter) line(line []byte) []transcript.Record {
	var e logEntry
	if json.Unmarshal(line, &e) != nil {
		return nil
	}
	switch e.Op {
	case opItem:
		it, ok := codexitem.DecodeDaemon(e.Method, e.Params)
		if !ok {
			return nil
		}
		return a.item(it, itemCompleted(e), false)
	case opHistory:
		it, ok := decodeHistory(e)
		if !ok {
			return nil
		}
		return a.item(it, itemCompleted(e), true)
	case opText:
		return a.agentDelta(e.ItemID, e.Text)
	case opOutput:
		return a.outputDelta(e.ItemID, e.Text)
	}
	return nil // model lines: lineModel reads them
}

// decodeHistory decodes a history line's item as the notification it
// stands for: item/completed when itemCompleted, else item/started, timed
// at the line's at. An item counted completed because its turn finished
// but still saying inProgress (an interrupted turn) is failed, so it never
// shows as running.
func decodeHistory(e logEntry) (codexitem.Item, bool) {
	done := itemCompleted(e)
	method, timeField := methodItemStarted, "startedAtMs"
	if done {
		method, timeField = methodItemCompleted, "completedAtMs"
	}
	p := map[string]any{"item": e.Item, "turnId": e.TurnID}
	if at, err := time.Parse(time.RFC3339Nano, e.At); err == nil {
		p[timeField] = at.UnixMilli()
	}
	params, err := json.Marshal(p)
	if err != nil {
		return codexitem.Item{}, false
	}
	it, ok := codexitem.DecodeDaemon(method, params)
	if ok && done && it.Status == codexitem.StatusInProgress {
		it.Status = codexitem.StatusFailed
	}
	return it, ok
}

// item records a started or completed item; seeded when it comes from
// history.
func (a *adapter) item(it codexitem.Item, done, seeded bool) []transcript.Record {
	if a.completed[it.ID] {
		return nil
	}
	if done {
		a.completed[it.ID] = true
		delete(a.items, it.ID)
		delete(a.seeded, it.ID)
		delete(a.text, it.ID)
		delete(a.output, it.ID)
		delete(a.orphans, it.ID)
		delete(a.dropped, it.ID)
		return transcript.CodexItemRecords(it, "")
	}
	if a.seeded[it.ID] && !seeded {
		return nil // history already showed it, as late as the subscribe
	}
	switch o, isOrphan := a.orphans[it.ID]; {
	case seeded:
		// A seeded item shows its history text and output until it
		// completes; its deltas are ignored (see seeded).
		a.seeded[it.ID] = true
		delete(a.text, it.ID)
		delete(a.orphans, it.ID)
		delete(a.dropped, it.ID)
		delete(a.output, it.ID)
		if it.Kind == codexitem.KindCommand && it.Output != "" {
			a.output[it.ID] = tail([]byte(it.Output))
		}
	case isOrphan:
		delete(a.orphans, it.ID)
		b := &strings.Builder{}
		b.WriteString(o.text.String())
		a.text[it.ID] = b
		if o.cut {
			a.seeded[it.ID] = true
		}
	case a.dropped[it.ID]:
		delete(a.dropped, it.ID)
		a.seeded[it.ID] = true
	}
	a.items[it.ID] = it
	return a.records(it.ID)
}

// records is an open item's records with what its deltas added.
func (a *adapter) records(id string) []transcript.Record {
	it := a.items[id]
	if b, ok := a.text[id]; ok && it.Kind == codexitem.KindAgent {
		it.Text = b.String()
	}
	return transcript.CodexItemRecords(it, string(a.output[id]))
}

// agentDelta adds agent message text. A seeded item keeps showing its
// history text until it completes: deltas since the subscribe overlap that
// text by an unknown amount.
func (a *adapter) agentDelta(id, delta string) []transcript.Record {
	if id == "" || a.completed[id] || a.seeded[id] {
		return nil
	}
	it, ok := a.items[id]
	if !ok {
		a.orphan(id, delta)
		return nil
	}
	if it.Kind != codexitem.KindAgent {
		return nil
	}
	b := a.text[id]
	if b == nil {
		b = &strings.Builder{}
		a.text[id] = b
	}
	b.WriteString(delta)
	return a.records(id)
}

// orphan keeps text for an item not started yet, within the bounds. An
// orphan cut at maxOrphanText, or dropped whole past maxOrphans (its ID
// remembered, at most maxDropped), ignores its deltas once started.
func (a *adapter) orphan(id, delta string) {
	if a.dropped[id] {
		return
	}
	o := a.orphans[id]
	if o == nil {
		if len(a.orphans) >= maxOrphans {
			a.drop(id)
			return
		}
		o = &orphan{}
		a.orphans[id] = o
	}
	room := maxOrphanText - o.text.Len()
	kept := cutRunes(delta, max(room, 0))
	o.text.WriteString(kept)
	if len(kept) < len(delta) {
		o.cut = true
	}
}

// drop remembers an orphan dropped whole, evicting the oldest past
// maxDropped.
func (a *adapter) drop(id string) {
	if a.dropped[id] {
		return
	}
	a.dropped[id] = true
	a.droppedQ = append(a.droppedQ, id)
	for len(a.droppedQ) > maxDropped {
		delete(a.dropped, a.droppedQ[0])
		a.droppedQ = a.droppedQ[1:]
	}
}

// cutRunes is s's first bytes, at most n, ending on a rune boundary.
func cutRunes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// outputDelta adds a running command's output, keeping its last maxOutput
// bytes. A seeded command shows its history output until it completes:
// deltas since the subscribe overlap it by an unknown amount, as for text.
//
// Output for a command not started yet is not kept: its ID is remembered
// (with the dropped orphans), and once started the command shows no
// output deltas until it completes, so what it shows is never a part cut
// out of the middle.
func (a *adapter) outputDelta(id, delta string) []transcript.Record {
	if id == "" || a.completed[id] {
		return nil
	}
	it, ok := a.items[id]
	if !ok {
		a.drop(id)
		return nil
	}
	if a.seeded[id] || it.Kind != codexitem.KindCommand {
		return nil
	}
	a.output[id] = tail(append(a.output[id], delta...))
	return a.records(id)
}

// tail is out's last maxOutput bytes, starting on a rune boundary (out
// itself when short enough).
func tail(out []byte) []byte {
	if len(out) <= maxOutput {
		return out
	}
	cut := len(out) - maxOutput
	for cut < len(out) && !utf8.RuneStart(out[cut]) {
		cut++
	}
	return append([]byte(nil), out[cut:]...)
}
