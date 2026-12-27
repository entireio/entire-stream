package devin

import (
	"encoding/json"
	"slices"
)

// The chain walking here is copied, adapted, from entire-agent-devin
// (github.com/entireio/external-agents, agents/entire-agent-devin), which
// reads the same database for checkpoints: a plugin there can't be imported.

// node is a row of Devin's message_nodes table.
type node struct {
	id      int64
	parent  *int64 // nil for a root
	message []byte // chat_message: JSON
	// summarizedFrom is, on the summary a compaction starts a new chain
	// with, the node the summary was made from; nil otherwise.
	summarizedFrom *int64
}

// messageID is the ID Devin gave the node's message, "" for none.
func (n node) messageID() string {
	var m struct {
		ID string `json:"message_id"`
	}
	_ = json.Unmarshal(n.message, &m) //nolint:errcheck // unreadable: no ID
	return m.ID
}

// conversation is the session's messages up to node head, oldest first, a
// message stored twice only once, in its first place and as last stored.
// Where a compaction started a new chain, the messages it summarized are
// found through the summary, and come before it. whole is false when some
// are missing on the way: rows the database no longer has.
func conversation(nodes []node, head *int64) (messages []node, whole bool) {
	byID := make(map[int64]node, len(nodes))
	summaries := map[string]*int64{} // by message ID: Devin may store the summary again
	for _, n := range nodes {
		byID[n.id] = n
		if n.summarizedFrom != nil {
			summaries[n.messageID()] = n.summarizedFrom
		}
	}
	whole = true
	var walked []node // newest first
	visited := map[int64]bool{}
	for head != nil {
		var from *int64
		for cur := head; cur != nil && !visited[*cur]; {
			visited[*cur] = true // also ends a cycle
			n, ok := byID[*cur]
			if !ok {
				whole = false
				break
			}
			walked = append(walked, n)
			if f := summaries[n.messageID()]; f != nil {
				from = f
			}
			cur = n.parent
		}
		head = from
	}
	slices.Reverse(walked)
	at := map[string]int{}
	for _, n := range walked {
		id := n.messageID()
		if i, seen := at[id]; seen && id != "" {
			messages[i] = n
			continue
		}
		at[id] = len(messages)
		messages = append(messages, n)
	}
	return messages, whole
}
