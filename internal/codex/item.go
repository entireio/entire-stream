package codex

import (
	"encoding/json"
	"strings"
)

// Log entry ops.
const (
	opItem    = "item"    // an item/started or item/completed notification
	opText    = "text"    // agent message deltas
	opOutput  = "output"  // command output deltas
	opModel   = "model"   // the thread's model
	opHistory = "history" // an item from thread/turns/list
)

// Item notification methods.
const (
	methodItemStarted   = "item/started"
	methodItemCompleted = "item/completed"
)

// statusInProgress is an open item's or turn's status.
const statusInProgress = "inProgress"

// itemCompleted is the one completion rule, shared by the log (dedupe) and
// the adapter: an item line of item/completed; a history line whose item
// has a final status (completed, failed, declined, in any casing), or has
// no status and a turn that isn't in progress (its text is then whole).
func itemCompleted(e logEntry) bool {
	switch e.Op {
	case opItem:
		return e.Method == methodItemCompleted
	case opHistory:
		item, ok := decodeItem(e.Item)
		if !ok {
			return false
		}
		if item.status == "" {
			return !strings.EqualFold(e.TurnStatus, statusInProgress)
		}
		return finalStatus(item.status)
	}
	return false
}

// finalStatus reports whether an item status is final.
func finalStatus(s string) bool {
	return strings.EqualFold(s, "completed") || strings.EqualFold(s, "failed") || strings.EqualFold(s, "declined")
}

// entryItemID is the ID of the item an entry is about ("" for none).
func entryItemID(e logEntry) string {
	switch e.Op {
	case opItem:
		var p struct {
			Item json.RawMessage `json:"item"`
		}
		if json.Unmarshal(e.Params, &p) != nil {
			return ""
		}
		item, _ := decodeItem(p.Item)
		return item.id
	case opHistory:
		item, _ := decodeItem(e.Item)
		return item.id
	}
	return e.ItemID
}

// itemHead is a ThreadItem's ID and status (a string; "" when absent).
type itemHead struct{ id, status string }

// decodeItem reads a ThreadItem's ID and status; false when it isn't an
// object with an ID.
func decodeItem(raw json.RawMessage) (itemHead, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return itemHead{}, false
	}
	var h itemHead
	if json.Unmarshal(fields["id"], &h.id) != nil || h.id == "" {
		return itemHead{}, false
	}
	_ = json.Unmarshal(fields["status"], &h.status) //nolint:errcheck // a status that isn't a string counts as none
	return h, true
}
