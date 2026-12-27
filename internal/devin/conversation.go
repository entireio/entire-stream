package devin

import (
	"encoding/json"
	"slices"
)

// The chain walking here is adapted from entire-agent-devin
// (github.com/entireio/external-agents, agents/entire-agent-devin), which
// reads the same database for checkpoints: a plugin there can't be imported.

// node is a row of Devin's message_nodes table.
type node struct {
	id      int64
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

// summaries is, by message ID, the node each compaction summary was made from:
// Devin may store the summary again without saying so.
type summaries map[string]int64

// forest is a session's rows: Devin only adds to them, so most are copies or
// branches the user left. Only the conversation's are loaded.
type forest struct {
	parents   map[int64]*int64 // every node's parent, nil for a root
	summaries summaries
	load      func(id int64) (node, error)
}

// conversation is the messages of f up to node head, oldest first, a message
// stored twice only once, in its first place and as last stored. Where a
// compaction started a new chain, the messages it summarized are found
// through the summary, and come before it. whole is false when some are
// missing on the way: rows the database no longer has.
func (f forest) conversation(head *int64) (messages []node, whole bool, err error) {
	whole = true
	var walked []node // newest first
	visited := map[int64]bool{}
	for head != nil {
		var from *int64
		for cur := head; cur != nil && !visited[*cur]; {
			visited[*cur] = true // also ends a cycle
			parent, ok := f.parents[*cur]
			if !ok {
				whole = false
				break
			}
			n, err := f.load(*cur)
			if err != nil {
				return nil, false, err
			}
			walked = append(walked, n)
			if n.summarizedFrom != nil {
				from = n.summarizedFrom
			} else if s, ok := f.summaries[n.messageID()]; ok {
				from = &s
			}
			cur = parent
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
	return messages, whole, nil
}
