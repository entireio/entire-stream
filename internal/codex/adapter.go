package codex

// The stream's adapter over the thread log: each item line mapped with the
// CLI's transcript.CodexNotificationRecords, the mapping the stored
// transcript (transcript.Convert) uses, so a completed item reads the same
// live and stored.

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/entireio/cli/transcript"
)

// Item types the adapter adds deltas to.
const (
	itemTypeAgent   = "agentMessage"
	itemTypeCommand = "commandExecution"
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
	items   map[string]openItem // latest state of items not yet completed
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
		items: map[string]openItem{}, seeded: map[string]bool{},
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

// openItem is the latest notification of an item not yet completed, as
// the CLI's mapping takes it.
type openItem struct {
	method string
	params json.RawMessage
	kind   string // the item's type: agentMessage, commandExecution, …
	ts     string // a history line's at: the fallback time
}

// itemFields are the few item fields the adapter reads itself.
type itemFields struct {
	ID     string          `json:"id"`
	Type   string          `json:"type"`
	Status json.RawMessage `json:"status"`
}

// line is one log line's records.
func (a *adapter) line(line []byte) []transcript.Record {
	var e logEntry
	if json.Unmarshal(line, &e) != nil {
		return nil
	}
	switch e.Op {
	case opItem:
		var p struct {
			Item itemFields `json:"item"`
		}
		if json.Unmarshal(e.Params, &p) != nil || p.Item.ID == "" {
			return nil
		}
		return a.item(p.Item.ID, openItem{method: e.Method, params: e.Params, kind: p.Item.Type}, itemCompleted(e), false, false)
	case opHistory:
		return a.history(e)
	case opText:
		return a.agentDelta(e.ItemID, e.Text)
	case opOutput:
		return a.outputDelta(e.ItemID, e.Text)
	}
	return nil // model lines: no records (sessionsource takes the model from usage records, which live Codex items lack)
}

// history maps a history line's item as the notification it stands for:
// item/completed when itemCompleted, else item/started, with the line's at
// as its fallback time. An item counted completed because its turn finished
// though its own status isn't final (an interrupted turn) is shown failed,
// never running.
func (a *adapter) history(e logEntry) []transcript.Record {
	var f itemFields
	if json.Unmarshal(e.Item, &f) != nil || f.ID == "" {
		return nil
	}
	done := itemCompleted(e)
	method := methodItemStarted
	if done {
		method = methodItemCompleted
	}
	params, err := json.Marshal(map[string]any{"item": e.Item, "turnId": e.TurnID})
	if err != nil {
		return nil
	}
	interrupted := done && !finalStatus(itemHead{Status: f.Status}.status())
	return a.item(f.ID, openItem{method: method, params: params, kind: f.Type, ts: e.At}, done, true, interrupted)
}

// item records a started or completed item; seeded when it comes from
// history.
func (a *adapter) item(id string, it openItem, done, seeded, interrupted bool) []transcript.Record {
	if a.completed[id] {
		return nil
	}
	if done {
		a.completed[id] = true
		delete(a.items, id)
		delete(a.seeded, id)
		delete(a.text, id)
		delete(a.output, id)
		delete(a.orphans, id)
		delete(a.dropped, id)
		recs, _ := transcript.CodexNotificationRecords(it.method, it.params, transcript.CodexLive{Interrupted: interrupted, TS: it.ts})
		return recs
	}
	if a.seeded[id] && !seeded {
		return nil // history already showed it, as late as the subscribe
	}
	switch o, isOrphan := a.orphans[id]; {
	case seeded:
		// A seeded item shows its history text and output until it
		// completes; its deltas are ignored (see seeded).
		a.seeded[id] = true
		delete(a.text, id)
		delete(a.orphans, id)
		delete(a.dropped, id)
		delete(a.output, id)
	case isOrphan:
		delete(a.orphans, id)
		b := &strings.Builder{}
		b.WriteString(o.text.String())
		a.text[id] = b
		if o.cut {
			a.seeded[id] = true
		}
	case a.dropped[id]:
		delete(a.dropped, id)
		a.seeded[id] = true
	}
	a.items[id] = it
	return a.records(id)
}

// records is an open item's records, with the text or output its deltas
// gave it (nil: its own).
func (a *adapter) records(id string) []transcript.Record {
	it := a.items[id]
	live := transcript.CodexLive{TS: it.ts}
	if b, ok := a.text[id]; ok && it.kind == itemTypeAgent {
		text := b.String()
		live.Text = &text
	}
	if out, ok := a.output[id]; ok && it.kind == itemTypeCommand {
		text := string(out)
		live.Output = &text
	}
	recs, _ := transcript.CodexNotificationRecords(it.method, it.params, live)
	return recs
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
	if it.kind != itemTypeAgent {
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
	if a.seeded[id] || it.kind != itemTypeCommand {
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
