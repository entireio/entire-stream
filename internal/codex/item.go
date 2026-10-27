package codex

import "encoding/json"

// Log entry ops.
const (
	opItem    = "item"    // an item/started or item/completed notification
	opText    = "text"    // agent message deltas
	opOutput  = "output"  // command output deltas
	opModel   = "model"   // the thread's model
	opHistory = "history" // an item from thread/turns/list
	opUsage   = "usage"   // a thread/tokenUsage/updated notification: a model call's token usage
)

// Item notification methods.
const (
	methodItemStarted   = "item/started"
	methodItemCompleted = "item/completed"
)

// Item and turn statuses.
const (
	statusInProgress = "inProgress"
	statusCompleted  = "completed"
)

// itemCompleted is the one completion rule, shared by the log (dedupe) and
// the adapter: an item line of item/completed; a history line whose item
// has a final status (completed, failed, declined, exactly as the daemon
// and the CLI's mapping spell them), or whose turn has finished (a turn
// status other than "" and inProgress: an interrupted or failed turn's
// items are done whatever their own status says).
func itemCompleted(e logEntry) bool {
	var item itemHead
	if e.Op == opHistory && json.Unmarshal(e.Item, &item) != nil {
		return false
	}
	return completedHead(e.Op, e.Method, e.TurnStatus, item)
}

// completedHead is itemCompleted on the fields it needs; item is a history
// line's item.
func completedHead(op, method, turnStatus string, item itemHead) bool {
	switch op {
	case opItem:
		return method == methodItemCompleted
	case opHistory:
		if item.ID == "" {
			return false
		}
		return finalStatus(item.status()) || (turnStatus != "" && turnStatus != statusInProgress)
	}
	return false
}

// finalStatus reports whether an item status is final.
func finalStatus(s string) bool {
	return s == statusCompleted || s == "failed" || s == "declined"
}

// itemHead is a ThreadItem's ID and raw status.
type itemHead struct {
	ID     string          `json:"id"`
	Status json.RawMessage `json:"status"`
}

// status is the item's status; "" when absent or not a string.
func (h itemHead) status() string {
	var s string
	if json.Unmarshal(h.Status, &s) != nil {
		return ""
	}
	return s
}

// entryItemID is the ID of the item an entry is about ("" for none).
func entryItemID(e logEntry) string {
	var item itemHead
	switch e.Op {
	case opItem:
		var p struct {
			Item itemHead `json:"item"`
		}
		if json.Unmarshal(e.Params, &p) != nil {
			return ""
		}
		return p.Item.ID
	case opHistory:
		if json.Unmarshal(e.Item, &item) != nil {
			return ""
		}
		return item.ID
	}
	return e.ItemID
}
